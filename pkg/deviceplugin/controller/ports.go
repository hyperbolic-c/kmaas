package controller

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/sangfor/maas/pkg/api"
)

// ErrClusterNotFound indicates that the requested cluster does not exist in the store.
var ErrClusterNotFound = errors.New("cluster not found")

// ClusterConfigPatch updates one or more cluster-level desired specifications atomically.
// Nil fields are left unchanged in the underlying store; Extensions merges keys into existing extensions.
type ClusterConfigPatch struct {
	PassthroughBootstrap *api.PassthroughBootstrapSpec `json:"passthroughBootstrap,omitempty"`
	PluginUpgrade        *api.PluginUpgradeSpec        `json:"pluginUpgrade,omitempty"`
	DeviceStack          *api.DeviceStackConfig        `json:"deviceStack,omitempty"`
	Extensions           map[string]json.RawMessage    `json:"extensions,omitempty"`
}

// DesiredStateStore persists desired device-plugin configuration in the management cluster (e.g., PG).
// Compute-cluster maas-manager instances periodically pull from this store.
type DesiredStateStore interface {
	UpsertClusterConfig(ctx context.Context, clusterID string, patch ClusterConfigPatch) (revision string, err error)
	GetClusterDesiredState(ctx context.Context, clusterID string) (*api.ClusterDesiredState, error)
	UpsertNodeSwitchTask(ctx context.Context, clusterID string, req api.SwitchRequest) (revision string, err error)
	DeleteNodeSwitchTask(ctx context.Context, clusterID, nodeName string) error
}

// ObservedStateStore persists and queries observed device-plugin status reported by compute clusters (e.g., PG).
type ObservedStateStore interface {
	SaveClusterObserved(ctx context.Context, status api.ClusterObservedStatus) error
	GetClusterObserved(ctx context.Context, clusterID string) (*api.ClusterObservedStatus, error)

	SaveNodeSwitchStatus(ctx context.Context, status api.SwitchStatus) error
	SaveDispatchedNodeSwitchStatus(ctx context.Context, status api.SwitchStatus) error
	GetNodeSwitchStatus(ctx context.Context, clusterID, nodeName string) (*api.SwitchStatus, error)
	ListNodeSwitchStatuses(ctx context.Context, clusterID string) ([]api.SwitchStatus, error)

	SaveNodeDeviceStack(ctx context.Context, status api.NodeDeviceStackStatus) error
	GetNodeDeviceStack(ctx context.Context, clusterID, nodeName string) (*api.NodeDeviceStackStatus, error)
	ListNodeDeviceStacks(ctx context.Context, clusterID string) ([]api.NodeDeviceStackStatus, error)
}

// Store combines DesiredStateStore and ObservedStateStore when backed by a single repository (e.g., PG).
type Store interface {
	DesiredStateStore
	ObservedStateStore
}

// PushNotifier is an optional hook for environments that also trigger immediate push delivery
// (e.g., legacy HTTP push compatibility or real-time wake-up notifications).
// Pure PG pull-sync deployments leave PushNotifier nil.
type PushNotifier interface {
	NotifyNodeSwitch(ctx context.Context, clusterID string, req api.SwitchRequest) (*api.SwitchStatus, error)
	NotifyPluginUpgrade(ctx context.Context, clusterID string, spec api.PluginUpgradeSpec) (*api.PluginUpgradeStatus, error)
	FetchPassthroughBootstrap(ctx context.Context, clusterID string) (*api.PassthroughBootstrapStatus, error)
}
