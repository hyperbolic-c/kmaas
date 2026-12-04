package docstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// DocumentBackend is the minimal 4-method JSONB storage contract for host frameworks
// that already maintain a generic cluster config/status table in PostgreSQL (e.g.,
// `(cluster_id, module_key, revision, payload_json)`).
// Implementing just these 4 methods automatically satisfies ALL controller and manager ports
// (including future custom Plugins via Extensions) with zero schema churn.
type DocumentBackend interface {
	GetDesiredDocument(ctx context.Context, clusterID string) (payload []byte, revision string, found bool, err error)
	UpsertDesiredDocument(ctx context.Context, clusterID string, revision string, payload []byte) error
	GetObservedDocument(ctx context.Context, clusterID string) (payload []byte, found bool, err error)
	UpsertObservedDocument(ctx context.Context, clusterID string, payload []byte) error
}

type observedBundle struct {
	Cluster      api.ClusterObservedStatus            `json:"cluster"`
	NodeSwitches map[string]api.SwitchStatus          `json:"nodeSwitches,omitempty"`
	DeviceStacks map[string]api.NodeDeviceStackStatus `json:"deviceStacks,omitempty"`
}

// Store bridges a minimal 4-method DocumentBackend to all device-plugin controller and manager ports.
type Store struct {
	backend DocumentBackend
	mu      sync.Mutex
}

// New constructs a Store backed by backend.
func New(backend DocumentBackend) (*Store, error) {
	if backend == nil {
		return nil, errors.New("docstore: backend is required")
	}
	return &Store{backend: backend}, nil
}

// --- Controller DesiredStateStore ---

func (s *Store) UpsertClusterConfig(ctx context.Context, clusterID string, patch dpcontroller.ClusterConfigPatch) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	cur, err := s.loadDesired(ctx, clusterID)
	if err != nil {
		return "", err
	}
	if cur == nil {
		cur = &api.ClusterDesiredState{ClusterID: clusterID}
	}
	if patch.PassthroughBootstrap != nil {
		cp := *patch.PassthroughBootstrap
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
	cur.Revision = cur.ComputeRevision()
	if err := s.saveDesired(ctx, cur); err != nil {
		return "", err
	}
	return cur.Revision, nil
}

func (s *Store) UpsertNodeSwitchTask(ctx context.Context, clusterID string, req api.SwitchRequest) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	cur, err := s.loadDesired(ctx, clusterID)
	if err != nil {
		return "", err
	}
	if cur == nil {
		cur = &api.ClusterDesiredState{ClusterID: clusterID}
	}
	replaced := false
	for i := range cur.NodeGPUModeTasks {
		if cur.NodeGPUModeTasks[i].NodeName == req.NodeName {
			cur.NodeGPUModeTasks[i] = req
			replaced = true
			break
		}
	}
	if !replaced {
		cur.NodeGPUModeTasks = append(cur.NodeGPUModeTasks, req)
	}
	sort.Slice(cur.NodeGPUModeTasks, func(i, j int) bool {
		return cur.NodeGPUModeTasks[i].NodeName < cur.NodeGPUModeTasks[j].NodeName
	})
	cur.UpdatedAt = time.Now().UTC()
	cur.Revision = cur.ComputeRevision()
	if err := s.saveDesired(ctx, cur); err != nil {
		return "", err
	}
	return cur.Revision, nil
}

func (s *Store) DeleteNodeSwitchTask(ctx context.Context, clusterID, nodeName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	cur, err := s.loadDesired(ctx, clusterID)
	if err != nil || cur == nil {
		return err
	}
	filtered := cur.NodeGPUModeTasks[:0]
	for _, t := range cur.NodeGPUModeTasks {
		if t.NodeName != nodeName {
			filtered = append(filtered, t)
		}
	}
	cur.NodeGPUModeTasks = filtered
	cur.UpdatedAt = time.Now().UTC()
	cur.Revision = cur.ComputeRevision()
	return s.saveDesired(ctx, cur)
}

func (s *Store) GetClusterDesiredState(ctx context.Context, clusterID string) (*api.ClusterDesiredState, error) {
	return s.loadDesired(ctx, clusterID)
}

// --- Manager DesiredStateSource ---

func (s *Store) PullDesiredState(ctx context.Context, clusterID string, lastRevision string) (*api.ClusterDesiredState, bool, error) {
	raw, rev, found, err := s.backend.GetDesiredDocument(ctx, clusterID)
	if err != nil || !found || len(raw) == 0 {
		return nil, false, err
	}
	if lastRevision != "" && rev != "" && rev == lastRevision {
		return nil, false, nil
	}
	var desired api.ClusterDesiredState
	if err := json.Unmarshal(raw, &desired); err != nil {
		return nil, false, fmt.Errorf("unmarshal desired document: %w", err)
	}
	if desired.Revision == "" {
		desired.Revision = desired.ComputeRevision()
	}
	if lastRevision != "" && desired.Revision == lastRevision {
		return nil, false, nil
	}
	return &desired, true, nil
}

// --- ObservedStateStore & ObservedStateSink & PluginStatusSink ---

func (s *Store) SaveClusterObserved(ctx context.Context, status api.ClusterObservedStatus) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	bundle, err := s.loadObserved(ctx, status.ClusterID)
	if err != nil {
		return err
	}
	if status.ObservedRevision != "" {
		bundle.Cluster.ObservedRevision = status.ObservedRevision
	}
	if status.PassthroughBootstrap != nil {
		incoming := *status.PassthroughBootstrap
		var prev api.PassthroughBootstrapStatus
		hasPrev := bundle.Cluster.PassthroughBootstrap != nil
		if hasPrev {
			prev = *bundle.Cluster.PassthroughBootstrap
		}
		if state.ShouldAcceptBootstrapStatus(prev, hasPrev, incoming) {
			if incoming.UpdatedAt.IsZero() {
				incoming.UpdatedAt = time.Now().UTC()
			}
			bundle.Cluster.PassthroughBootstrap = &incoming
		}
	}
	if status.PluginUpgrade != nil {
		incoming := *status.PluginUpgrade
		var prev api.PluginUpgradeStatus
		hasPrev := bundle.Cluster.PluginUpgrade != nil
		if hasPrev {
			prev = *bundle.Cluster.PluginUpgrade
		}
		if state.ShouldAcceptUpgradeStatus(prev, hasPrev, incoming) {
			if incoming.UpdatedAt.IsZero() {
				incoming.UpdatedAt = time.Now().UTC()
			}
			bundle.Cluster.PluginUpgrade = &incoming
		}
	}
	if len(status.Extensions) > 0 {
		if bundle.Cluster.Extensions == nil {
			bundle.Cluster.Extensions = make(map[string]json.RawMessage, len(status.Extensions))
		}
		for k, v := range status.Extensions {
			bundle.Cluster.Extensions[k] = append(json.RawMessage(nil), v...)
		}
	}
	bundle.Cluster.UpdatedAt = time.Now().UTC()
	return s.saveObserved(ctx, status.ClusterID, bundle)
}

func (s *Store) GetClusterObserved(ctx context.Context, clusterID string) (*api.ClusterObservedStatus, error) {
	raw, found, err := s.backend.GetObservedDocument(ctx, clusterID)
	if err != nil || !found || len(raw) == 0 {
		return nil, err
	}
	var bundle observedBundle
	if err := json.Unmarshal(raw, &bundle); err != nil {
		return nil, err
	}
	cp := bundle.Cluster
	return &cp, nil
}

func (s *Store) SaveNodeSwitchStatus(ctx context.Context, status api.SwitchStatus) error {
	return s.saveSwitch(ctx, status, false)
}

func (s *Store) SaveDispatchedNodeSwitchStatus(ctx context.Context, status api.SwitchStatus) error {
	return s.saveSwitch(ctx, status, true)
}

func (s *Store) saveSwitch(ctx context.Context, status api.SwitchStatus, dispatched bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	bundle, err := s.loadObserved(ctx, status.ClusterID)
	if err != nil {
		return err
	}
	if bundle.NodeSwitches == nil {
		bundle.NodeSwitches = make(map[string]api.SwitchStatus)
	}
	prev, ok := bundle.NodeSwitches[status.NodeName]
	if dispatched {
		if !state.ShouldAcceptDispatchedSwitchStatus(prev, ok, status) {
			return nil
		}
	} else {
		if !state.ShouldAcceptSwitchStatus(prev, ok, status) {
			return nil
		}
	}
	bundle.NodeSwitches[status.NodeName] = status
	return s.saveObserved(ctx, status.ClusterID, bundle)
}

func (s *Store) GetNodeSwitchStatus(ctx context.Context, clusterID, nodeName string) (*api.SwitchStatus, error) {
	bundle, err := s.loadObserved(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	st, ok := bundle.NodeSwitches[nodeName]
	if !ok {
		return nil, nil
	}
	return &st, nil
}

func (s *Store) ListNodeSwitchStatuses(ctx context.Context, clusterID string) ([]api.SwitchStatus, error) {
	bundle, err := s.loadObserved(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	out := make([]api.SwitchStatus, 0, len(bundle.NodeSwitches))
	for _, st := range bundle.NodeSwitches {
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NodeName < out[j].NodeName })
	return out, nil
}

func (s *Store) LoadNodeSwitchStatuses(ctx context.Context, clusterID string) ([]api.SwitchStatus, error) {
	return s.ListNodeSwitchStatuses(ctx, clusterID)
}

func (s *Store) SaveNodeDeviceStack(ctx context.Context, status api.NodeDeviceStackStatus) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	bundle, err := s.loadObserved(ctx, status.ClusterID)
	if err != nil {
		return err
	}
	if bundle.DeviceStacks == nil {
		bundle.DeviceStacks = make(map[string]api.NodeDeviceStackStatus)
	}
	prev, ok := bundle.DeviceStacks[status.NodeName]
	if !state.ShouldAcceptNodeDeviceStackStatus(prev, ok, status) {
		return nil
	}
	bundle.DeviceStacks[status.NodeName] = status
	return s.saveObserved(ctx, status.ClusterID, bundle)
}

func (s *Store) GetNodeDeviceStack(ctx context.Context, clusterID, nodeName string) (*api.NodeDeviceStackStatus, error) {
	bundle, err := s.loadObserved(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	st, ok := bundle.DeviceStacks[nodeName]
	if !ok {
		return nil, nil
	}
	return &st, nil
}

func (s *Store) ListNodeDeviceStacks(ctx context.Context, clusterID string) ([]api.NodeDeviceStackStatus, error) {
	bundle, err := s.loadObserved(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	out := make([]api.NodeDeviceStackStatus, 0, len(bundle.DeviceStacks))
	for _, st := range bundle.DeviceStacks {
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NodeName < out[j].NodeName })
	return out, nil
}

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

func (s *Store) ReportPluginStatus(ctx context.Context, record api.PluginStatusRecord) error {
	return s.SaveClusterObserved(ctx, api.ClusterObservedStatus{
		ClusterID: record.ClusterID,
		Extensions: map[string]json.RawMessage{
			record.StorageKey(): append(json.RawMessage(nil), record.Payload...),
		},
		UpdatedAt: record.UpdatedAt,
	})
}

// --- helpers ---

func (s *Store) loadDesired(ctx context.Context, clusterID string) (*api.ClusterDesiredState, error) {
	raw, _, found, err := s.backend.GetDesiredDocument(ctx, clusterID)
	if err != nil || !found || len(raw) == 0 {
		return nil, err
	}
	var desired api.ClusterDesiredState
	if err := json.Unmarshal(raw, &desired); err != nil {
		return nil, fmt.Errorf("unmarshal desired document: %w", err)
	}
	return &desired, nil
}

func (s *Store) saveDesired(ctx context.Context, desired *api.ClusterDesiredState) error {
	raw, err := json.Marshal(desired)
	if err != nil {
		return fmt.Errorf("marshal desired document: %w", err)
	}
	return s.backend.UpsertDesiredDocument(ctx, desired.ClusterID, desired.Revision, raw)
}

func (s *Store) loadObserved(ctx context.Context, clusterID string) (*observedBundle, error) {
	raw, found, err := s.backend.GetObservedDocument(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	if !found || len(raw) == 0 {
		return &observedBundle{
			Cluster: api.ClusterObservedStatus{ClusterID: clusterID},
		}, nil
	}
	var bundle observedBundle
	if err := json.Unmarshal(raw, &bundle); err != nil {
		return nil, fmt.Errorf("unmarshal observed document: %w", err)
	}
	if bundle.Cluster.ClusterID == "" {
		bundle.Cluster.ClusterID = clusterID
	}
	return &bundle, nil
}

func (s *Store) saveObserved(ctx context.Context, clusterID string, bundle *observedBundle) error {
	raw, err := json.Marshal(bundle)
	if err != nil {
		return fmt.Errorf("marshal observed document: %w", err)
	}
	return s.backend.UpsertObservedDocument(ctx, clusterID, raw)
}
