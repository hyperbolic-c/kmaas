package memstore

import (
	"context"
	"encoding/json"
	"sort"
	"sync"
	"time"

	"github.com/sangfor/maas/pkg/api"
	dpcontroller "github.com/sangfor/maas/pkg/deviceplugin/controller"
	dpmanager "github.com/sangfor/maas/pkg/deviceplugin/manager"
	"github.com/sangfor/maas/pkg/deviceplugin/state"
)

var (
	_ dpcontroller.Store           = (*Store)(nil)
	_ dpmanager.DesiredStateSource = (*Store)(nil)
	_ dpmanager.ObservedStateSink  = (*Store)(nil)
	_ dpmanager.PluginStatusSink   = (*Store)(nil)
	_ dpmanager.StateHydrator      = (*Store)(nil)
)

// Store is a concurrency-safe in-memory implementation of both management-cluster controller
// store ports and compute-cluster manager pull/report ports. It is ideal for unit tests,
// pull-sync integration tests, and local development without PostgreSQL.
type Store struct {
	mu sync.RWMutex

	clusterDesired map[string]*api.ClusterDesiredState
	nodeTasks      map[string]map[string]api.SwitchRequest

	clusterObserved map[string]*api.ClusterObservedStatus
	switchStatuses  map[string]map[string]api.SwitchStatus
	deviceStacks    map[string]map[string]api.NodeDeviceStackStatus
}

// New constructs an empty in-memory Store.
func New() *Store {
	return &Store{
		clusterDesired:  make(map[string]*api.ClusterDesiredState),
		nodeTasks:       make(map[string]map[string]api.SwitchRequest),
		clusterObserved: make(map[string]*api.ClusterObservedStatus),
		switchStatuses:  make(map[string]map[string]api.SwitchStatus),
		deviceStacks:    make(map[string]map[string]api.NodeDeviceStackStatus),
	}
}

// --- Controller DesiredStateStore ---

func (s *Store) UpsertClusterConfig(_ context.Context, clusterID string, patch dpcontroller.ClusterConfigPatch) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	cur := s.ensureDesiredLocked(clusterID)
	if patch.PassthroughBootstrap != nil {
		cp := *patch.PassthroughBootstrap
		if len(patch.PassthroughBootstrap.NodeSelector) > 0 {
			cp.NodeSelector = make(map[string]string, len(patch.PassthroughBootstrap.NodeSelector))
			for k, v := range patch.PassthroughBootstrap.NodeSelector {
				cp.NodeSelector[k] = v
			}
		}
		cur.PassthroughBootstrap = &cp
	}
	if patch.PluginUpgrade != nil {
		cp := *patch.PluginUpgrade
		cur.PluginUpgrade = &cp
	}
	if patch.DeviceStack != nil {
		cp := *patch.DeviceStack
		cur.DeviceStack = &cp
	}
	if len(patch.Extensions) > 0 {
		if cur.Extensions == nil {
			cur.Extensions = make(map[string]json.RawMessage, len(patch.Extensions))
		}
		for k, v := range patch.Extensions {
			cur.Extensions[k] = append(json.RawMessage(nil), v...)
		}
	}
	cur.UpdatedAt = time.Now().UTC()
	cur.Revision = s.computeRevisionLocked(clusterID)
	return cur.Revision, nil
}

func (s *Store) UpsertNodeSwitchTask(_ context.Context, clusterID string, req api.SwitchRequest) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	cur := s.ensureDesiredLocked(clusterID)
	if s.nodeTasks[clusterID] == nil {
		s.nodeTasks[clusterID] = make(map[string]api.SwitchRequest)
	}
	s.nodeTasks[clusterID][req.NodeName] = req
	cur.UpdatedAt = time.Now().UTC()
	cur.Revision = s.computeRevisionLocked(clusterID)
	return cur.Revision, nil
}

func (s *Store) DeleteNodeSwitchTask(_ context.Context, clusterID, nodeName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if tasks := s.nodeTasks[clusterID]; tasks != nil {
		delete(tasks, nodeName)
	}
	if cur, ok := s.clusterDesired[clusterID]; ok {
		cur.UpdatedAt = time.Now().UTC()
		cur.Revision = s.computeRevisionLocked(clusterID)
	}
	return nil
}

func (s *Store) GetClusterDesiredState(_ context.Context, clusterID string) (*api.ClusterDesiredState, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	snap := s.snapshotDesiredLocked(clusterID)
	if snap == nil {
		return nil, nil
	}
	return snap, nil
}

// --- Manager DesiredStateSource ---

func (s *Store) PullDesiredState(_ context.Context, clusterID string, lastRevision string) (*api.ClusterDesiredState, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	snap := s.snapshotDesiredLocked(clusterID)
	if snap == nil {
		return nil, false, nil
	}
	if lastRevision != "" && snap.Revision == lastRevision {
		return nil, false, nil
	}
	return snap, true, nil
}

// --- Controller ObservedStateStore & Manager ObservedStateSink ---

func (s *Store) SaveClusterObserved(_ context.Context, status api.ClusterObservedStatus) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	cur, ok := s.clusterObserved[status.ClusterID]
	if !ok {
		cur = &api.ClusterObservedStatus{ClusterID: status.ClusterID}
		s.clusterObserved[status.ClusterID] = cur
	}
	if status.ObservedRevision != "" {
		cur.ObservedRevision = status.ObservedRevision
	}
	if status.PassthroughBootstrap != nil {
		incoming := *status.PassthroughBootstrap
		var prev api.PassthroughBootstrapStatus
		hasPrev := cur.PassthroughBootstrap != nil
		if hasPrev {
			prev = *cur.PassthroughBootstrap
		}
		if state.ShouldAcceptBootstrapStatus(prev, hasPrev, incoming) {
			if incoming.UpdatedAt.IsZero() {
				incoming.UpdatedAt = time.Now().UTC()
			}
			cur.PassthroughBootstrap = &incoming
		}
	}
	if status.PluginUpgrade != nil {
		incoming := *status.PluginUpgrade
		var prev api.PluginUpgradeStatus
		hasPrev := cur.PluginUpgrade != nil
		if hasPrev {
			prev = *cur.PluginUpgrade
		}
		if state.ShouldAcceptUpgradeStatus(prev, hasPrev, incoming) {
			if incoming.UpdatedAt.IsZero() {
				incoming.UpdatedAt = time.Now().UTC()
			}
			cur.PluginUpgrade = &incoming
		}
	}
	if len(status.Extensions) > 0 {
		if cur.Extensions == nil {
			cur.Extensions = make(map[string]json.RawMessage, len(status.Extensions))
		}
		for k, v := range status.Extensions {
			cur.Extensions[k] = append(json.RawMessage(nil), v...)
		}
	}
	if !status.UpdatedAt.IsZero() {
		cur.UpdatedAt = status.UpdatedAt
	} else {
		cur.UpdatedAt = time.Now().UTC()
	}
	return nil
}

func (s *Store) GetClusterObserved(_ context.Context, clusterID string) (*api.ClusterObservedStatus, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	cur, ok := s.clusterObserved[clusterID]
	if !ok || cur == nil {
		return nil, nil
	}
	cp := *cur
	if cur.PassthroughBootstrap != nil {
		b := *cur.PassthroughBootstrap
		cp.PassthroughBootstrap = &b
	}
	if cur.PluginUpgrade != nil {
		u := *cur.PluginUpgrade
		cp.PluginUpgrade = &u
	}
	if len(cur.Extensions) > 0 {
		cp.Extensions = make(map[string]json.RawMessage, len(cur.Extensions))
		for k, v := range cur.Extensions {
			cp.Extensions[k] = append(json.RawMessage(nil), v...)
		}
	}
	return &cp, nil
}

func (s *Store) SaveNodeSwitchStatus(_ context.Context, status api.SwitchStatus) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.switchStatuses[status.ClusterID] == nil {
		s.switchStatuses[status.ClusterID] = make(map[string]api.SwitchStatus)
	}
	prev, ok := s.switchStatuses[status.ClusterID][status.NodeName]
	if !state.ShouldAcceptSwitchStatus(prev, ok, status) {
		return nil
	}
	s.switchStatuses[status.ClusterID][status.NodeName] = status
	return nil
}

func (s *Store) SaveDispatchedNodeSwitchStatus(_ context.Context, status api.SwitchStatus) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.switchStatuses[status.ClusterID] == nil {
		s.switchStatuses[status.ClusterID] = make(map[string]api.SwitchStatus)
	}
	prev, ok := s.switchStatuses[status.ClusterID][status.NodeName]
	if !state.ShouldAcceptDispatchedSwitchStatus(prev, ok, status) {
		return nil
	}
	s.switchStatuses[status.ClusterID][status.NodeName] = status
	return nil
}

func (s *Store) GetNodeSwitchStatus(_ context.Context, clusterID, nodeName string) (*api.SwitchStatus, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	nodes := s.switchStatuses[clusterID]
	if nodes == nil {
		return nil, nil
	}
	st, ok := nodes[nodeName]
	if !ok {
		return nil, nil
	}
	return &st, nil
}

func (s *Store) ListNodeSwitchStatuses(_ context.Context, clusterID string) ([]api.SwitchStatus, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	nodes := s.switchStatuses[clusterID]
	out := make([]api.SwitchStatus, 0, len(nodes))
	for _, st := range nodes {
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NodeName < out[j].NodeName })
	return out, nil
}

// LoadNodeSwitchStatuses implements dpmanager.StateHydrator.
func (s *Store) LoadNodeSwitchStatuses(ctx context.Context, clusterID string) ([]api.SwitchStatus, error) {
	return s.ListNodeSwitchStatuses(ctx, clusterID)
}

func (s *Store) SaveNodeDeviceStack(_ context.Context, status api.NodeDeviceStackStatus) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.deviceStacks[status.ClusterID] == nil {
		s.deviceStacks[status.ClusterID] = make(map[string]api.NodeDeviceStackStatus)
	}
	prev, ok := s.deviceStacks[status.ClusterID][status.NodeName]
	if !state.ShouldAcceptNodeDeviceStackStatus(prev, ok, status) {
		return nil
	}
	s.deviceStacks[status.ClusterID][status.NodeName] = status
	return nil
}

func (s *Store) GetNodeDeviceStack(_ context.Context, clusterID, nodeName string) (*api.NodeDeviceStackStatus, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	nodes := s.deviceStacks[clusterID]
	if nodes == nil {
		return nil, nil
	}
	st, ok := nodes[nodeName]
	if !ok {
		return nil, nil
	}
	return &st, nil
}

func (s *Store) ListNodeDeviceStacks(_ context.Context, clusterID string) ([]api.NodeDeviceStackStatus, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	nodes := s.deviceStacks[clusterID]
	out := make([]api.NodeDeviceStackStatus, 0, len(nodes))
	for _, st := range nodes {
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NodeName < out[j].NodeName })
	return out, nil
}

// --- Manager ObservedStateSink convenience methods ---

func (s *Store) ReportPassthroughBootstrap(ctx context.Context, status api.PassthroughBootstrapStatus) error {
	cp := status
	return s.SaveClusterObserved(ctx, api.ClusterObservedStatus{
		ClusterID:            status.ClusterID,
		PassthroughBootstrap: &cp,
		UpdatedAt:            status.UpdatedAt,
	})
}

func (s *Store) ReportPluginUpgrade(ctx context.Context, status api.PluginUpgradeStatus) error {
	cp := status
	return s.SaveClusterObserved(ctx, api.ClusterObservedStatus{
		ClusterID:     status.ClusterID,
		PluginUpgrade: &cp,
		UpdatedAt:     status.UpdatedAt,
	})
}

func (s *Store) ReportNodeSwitchStatus(ctx context.Context, status api.SwitchStatus) error {
	return s.SaveNodeSwitchStatus(ctx, status)
}

func (s *Store) ReportNodeDeviceStack(ctx context.Context, status api.NodeDeviceStackStatus) error {
	return s.SaveNodeDeviceStack(ctx, status)
}

// ReportPluginStatus implements dpmanager.PluginStatusSink.
func (s *Store) ReportPluginStatus(ctx context.Context, record api.PluginStatusRecord) error {
	return s.SaveClusterObserved(ctx, api.ClusterObservedStatus{
		ClusterID: record.ClusterID,
		Extensions: map[string]json.RawMessage{
			record.StorageKey(): append(json.RawMessage(nil), record.Payload...),
		},
		UpdatedAt: record.UpdatedAt,
	})
}

// --- internal helpers ---

func (s *Store) ensureDesiredLocked(clusterID string) *api.ClusterDesiredState {
	cur, ok := s.clusterDesired[clusterID]
	if !ok {
		cur = &api.ClusterDesiredState{ClusterID: clusterID}
		s.clusterDesired[clusterID] = cur
	}
	return cur
}

func (s *Store) snapshotDesiredLocked(clusterID string) *api.ClusterDesiredState {
	cur, ok := s.clusterDesired[clusterID]
	tasksMap := s.nodeTasks[clusterID]
	if !ok && len(tasksMap) == 0 {
		return nil
	}
	var out api.ClusterDesiredState
	if cur != nil {
		out = *cur
		if cur.PassthroughBootstrap != nil {
			b := *cur.PassthroughBootstrap
			if len(cur.PassthroughBootstrap.NodeSelector) > 0 {
				b.NodeSelector = make(map[string]string, len(cur.PassthroughBootstrap.NodeSelector))
				for k, v := range cur.PassthroughBootstrap.NodeSelector {
					b.NodeSelector[k] = v
				}
			}
			out.PassthroughBootstrap = &b
		}
		if cur.PluginUpgrade != nil {
			u := *cur.PluginUpgrade
			out.PluginUpgrade = &u
		}
		if cur.DeviceStack != nil {
			d := *cur.DeviceStack
			out.DeviceStack = &d
		}
		if len(cur.Extensions) > 0 {
			out.Extensions = make(map[string]json.RawMessage, len(cur.Extensions))
			for k, v := range cur.Extensions {
				out.Extensions[k] = append(json.RawMessage(nil), v...)
			}
		}
	} else {
		out.ClusterID = clusterID
	}
	if len(tasksMap) > 0 {
		tasks := make([]api.SwitchRequest, 0, len(tasksMap))
		for _, t := range tasksMap {
			tasks = append(tasks, t)
		}
		sort.Slice(tasks, func(i, j int) bool { return tasks[i].NodeName < tasks[j].NodeName })
		out.NodeGPUModeTasks = tasks
	}
	if out.Revision == "" {
		out.Revision = out.ComputeRevision()
	}
	return &out
}

func (s *Store) computeRevisionLocked(clusterID string) string {
	snap := s.snapshotDesiredLocked(clusterID)
	if snap == nil {
		return ""
	}
	return snap.ComputeRevision()
}
