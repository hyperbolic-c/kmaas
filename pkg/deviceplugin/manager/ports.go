package manager

import (
	"context"

	"github.com/sangfor/maas/pkg/api"
	corev1 "k8s.io/api/core/v1"
)

// DesiredStateSource pulls the latest desired device-plugin configuration for a compute cluster.
// Host frameworks may back this with a direct cross-cluster PostgreSQL query or a management-cluster RPC/HTTP pull API.
type DesiredStateSource interface {
	// PullDesiredState retrieves the latest desired state for clusterID.
	// When lastRevision matches the current revision on the source, implementations should return (nil, false, nil).
	PullDesiredState(ctx context.Context, clusterID string, lastRevision string) (state *api.ClusterDesiredState, changed bool, err error)
}

// ObservedStateSink reports observed device-plugin states from the compute cluster back to
// PostgreSQL or the management-cluster control plane.
type ObservedStateSink interface {
	ReportPassthroughBootstrap(ctx context.Context, status api.PassthroughBootstrapStatus) error
	ReportPluginUpgrade(ctx context.Context, status api.PluginUpgradeStatus) error
	ReportNodeSwitchStatus(ctx context.Context, status api.SwitchStatus) error
	ReportNodeDeviceStack(ctx context.Context, status api.NodeDeviceStackStatus) error
}

// StateHydrator is an optional interface implemented by ObservedStateSink or DesiredStateSource
// (or passed explicitly via Options.StateHydrator) to restore previously recorded node GPU mode
// switch statuses on manager startup. This prevents periodic pull loops from re-executing already-terminal
// tasks after a maas-manager restart while allowing interrupted non-terminal tasks to resume cleanly.
type StateHydrator interface {
	LoadNodeSwitchStatuses(ctx context.Context, clusterID string) ([]api.SwitchStatus, error)
}

// GPUDetector optionally overrides NVIDIA GPU node detection logic.
type GPUDetector interface {
	IsNvidiaNode(ctx context.Context, node *corev1.Node) (bool, string)
}

// OccupancyChecker optionally overrides GPU workload occupancy detection on a node.
type OccupancyChecker interface {
	FindOccupyingPods(ctx context.Context, nodeName string) ([]string, error)
}

// NopObservedStateSink discards all status reports (used when running purely locally without a control plane).
type NopObservedStateSink struct{}

func (NopObservedStateSink) ReportPassthroughBootstrap(context.Context, api.PassthroughBootstrapStatus) error {
	return nil
}
func (NopObservedStateSink) ReportPluginUpgrade(context.Context, api.PluginUpgradeStatus) error {
	return nil
}
func (NopObservedStateSink) ReportNodeSwitchStatus(context.Context, api.SwitchStatus) error {
	return nil
}
func (NopObservedStateSink) ReportNodeDeviceStack(context.Context, api.NodeDeviceStackStatus) error {
	return nil
}
