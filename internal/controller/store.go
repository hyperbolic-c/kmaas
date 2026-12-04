package controller

import (
	"sort"
	"sync"
	"time"

	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/deviceplugin/state"
)

// Store persists registered compute clusters, node GPU mode switch statuses,
// cluster-level plugin upgrade statuses, and default passthrough bootstrap statuses.
type Store interface {
	SaveCluster(reg api.ClusterRegistration)
	GetCluster(clusterID string) (api.ClusterRegistration, bool)
	ListClusters() []api.ClusterRegistration
	SaveStatus(status api.SwitchStatus)
	SaveDispatchedStatus(status api.SwitchStatus)
	GetStatus(clusterID, nodeName string) (api.SwitchStatus, bool)
	ListStatuses(clusterID string) []api.SwitchStatus
	SavePluginUpgradeStatus(status api.PluginUpgradeStatus)
	GetPluginUpgradeStatus(clusterID string) (api.PluginUpgradeStatus, bool)
	SavePassthroughBootstrapStatus(status api.PassthroughBootstrapStatus)
	GetPassthroughBootstrapStatus(clusterID string) (api.PassthroughBootstrapStatus, bool)
}

// MemoryStore is a concurrency-safe in-memory implementation of Store.
type MemoryStore struct {
	mu                   sync.RWMutex
	clusters             map[string]api.ClusterRegistration
	statuses             map[string]map[string]api.SwitchStatus
	pluginUpgrades       map[string]api.PluginUpgradeStatus
	passthroughBootstrap map[string]api.PassthroughBootstrapStatus
}

// NewMemoryStore constructs an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		clusters:             make(map[string]api.ClusterRegistration),
		statuses:             make(map[string]map[string]api.SwitchStatus),
		pluginUpgrades:       make(map[string]api.PluginUpgradeStatus),
		passthroughBootstrap: make(map[string]api.PassthroughBootstrapStatus),
	}
}

func (m *MemoryStore) SaveCluster(reg api.ClusterRegistration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.clusters[reg.ClusterID] = reg
}

func (m *MemoryStore) GetCluster(clusterID string) (api.ClusterRegistration, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	c, ok := m.clusters[clusterID]
	return c, ok
}

func (m *MemoryStore) ListClusters() []api.ClusterRegistration {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]api.ClusterRegistration, 0, len(m.clusters))
	for _, c := range m.clusters {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ClusterID < out[j].ClusterID
	})
	return out
}

// SaveStatus persists a callback status update, ignoring stale or out-of-order updates:
//   - If a newer task is already recorded and the incoming TaskID differs, ignore older callbacks.
//   - For the same TaskID, never regress a terminal phase back to a non-terminal phase,
//     and ignore strictly older UpdatedAt timestamps.
func (m *MemoryStore) SaveStatus(status api.SwitchStatus) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.statuses[status.ClusterID] == nil {
		m.statuses[status.ClusterID] = make(map[string]api.SwitchStatus)
	}
	prev, ok := m.statuses[status.ClusterID][status.NodeName]
	if !state.ShouldAcceptSwitchStatus(prev, ok, status) {
		return
	}
	m.statuses[status.ClusterID][status.NodeName] = status
}

// SaveDispatchedStatus saves the initial dispatch response unless a callback for
// the same task has already advanced the status past Pending.
func (m *MemoryStore) SaveDispatchedStatus(status api.SwitchStatus) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.statuses[status.ClusterID] == nil {
		m.statuses[status.ClusterID] = make(map[string]api.SwitchStatus)
	}
	prev, ok := m.statuses[status.ClusterID][status.NodeName]
	if !state.ShouldAcceptDispatchedSwitchStatus(prev, ok, status) {
		return
	}
	m.statuses[status.ClusterID][status.NodeName] = status
}

func (m *MemoryStore) GetStatus(clusterID, nodeName string) (api.SwitchStatus, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	nodes := m.statuses[clusterID]
	if nodes == nil {
		return api.SwitchStatus{}, false
	}
	st, ok := nodes[nodeName]
	return st, ok
}

func (m *MemoryStore) ListStatuses(clusterID string) []api.SwitchStatus {
	m.mu.RLock()
	defer m.mu.RUnlock()
	nodes := m.statuses[clusterID]
	out := make([]api.SwitchStatus, 0, len(nodes))
	for _, st := range nodes {
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].NodeName < out[j].NodeName
	})
	return out
}

func (m *MemoryStore) SavePluginUpgradeStatus(status api.PluginUpgradeStatus) {
	m.mu.Lock()
	defer m.mu.Unlock()
	prev, ok := m.pluginUpgrades[status.ClusterID]
	if !state.ShouldAcceptUpgradeStatus(prev, ok, status) {
		return
	}
	m.pluginUpgrades[status.ClusterID] = status
}

func (m *MemoryStore) GetPluginUpgradeStatus(clusterID string) (api.PluginUpgradeStatus, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	st, ok := m.pluginUpgrades[clusterID]
	return st, ok
}

// SavePassthroughBootstrapStatus stores cluster passthrough bootstrap status while defending against
// stale, out-of-order, missing-timestamp, or equal-timestamp regression callbacks.
func (m *MemoryStore) SavePassthroughBootstrapStatus(status api.PassthroughBootstrapStatus) {
	m.mu.Lock()
	defer m.mu.Unlock()
	prev, ok := m.passthroughBootstrap[status.ClusterID]
	if !state.ShouldAcceptBootstrapStatus(prev, ok, status) {
		return
	}
	if status.UpdatedAt.IsZero() {
		status.UpdatedAt = time.Now().UTC()
	}
	m.passthroughBootstrap[status.ClusterID] = status
}

func (m *MemoryStore) GetPassthroughBootstrapStatus(clusterID string) (api.PassthroughBootstrapStatus, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	st, ok := m.passthroughBootstrap[clusterID]
	return st, ok
}
