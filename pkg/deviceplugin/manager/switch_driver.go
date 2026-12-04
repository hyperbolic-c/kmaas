package manager

import (
	"context"

	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
)

// ModeSwitchDriver is the public pluggable contract for adding new accelerator mode transitions
// (e.g., Huawei Ascend NPU passthrough -> vNPU, Hygon DCU -> vDCU, or reverse passthrough)
// into ManagerModule's shared SwitchEngine.
//
// All common safety invariants (timeout guard, TOCTOU-free Cordon + occupancy rollback,
// TaskID idempotency, restart hydration, switching label lifecycle, requeue polling, and
// final Uncordon) are handled automatically by ManagerModule; drivers only implement the
// vendor-specific hardware check, plugin uninstall/install, and readiness verification hooks.
type ModeSwitchDriver interface {
	Name() string
	Vendor() api.AcceleratorVendor
	Supports(fromMode, toMode api.GPUMode) bool
	ModeLabelKey() string
	CurrentMode(node *corev1.Node) api.GPUMode
	DeviceInUseReason() string
	ValidateRequest(req api.SwitchRequest) error

	DetectHardware(ctx context.Context, node *corev1.Node) (ok bool, reason, detail string)
	CheckExternalConflict(ctx context.Context, node *corev1.Node, req api.SwitchRequest) (conflict string, err error)
	ValidateClusterGuards(ctx context.Context, node *corev1.Node, req api.SwitchRequest) (refuseReason, detail string, err error)
	FindOccupyingPods(ctx context.Context, nodeName string) ([]string, error)

	DeactivateSource(ctx context.Context, node *corev1.Node, req api.SwitchRequest) error
	IsSourceActiveOnNode(ctx context.Context, nodeName string) (active bool, detail string, err error)

	ActivateTarget(ctx context.Context, node *corev1.Node, req api.SwitchRequest) error
	IsTargetReadyOnNode(ctx context.Context, node *corev1.Node, req api.SwitchRequest) (ready bool, detail string, err error)
}

// ResourceOccupancyConfig configures the reusable Kubernetes Pod occupancy checker
// for any vendor ModeSwitchDriver (e.g., Ascend NPU, Hygon DCU, MetaX GPU).
type ResourceOccupancyConfig struct {
	PluginNamespace  string
	ResourceNames    []corev1.ResourceName
	ResourcePrefixes []string
	ExemptPodLabels  map[string][]string
}

// NewResourceOccupancyChecker constructs a reusable Kubernetes Pod occupancy checker
// so custom ModeSwitchDrivers do not have to reimplement pod/resource scanning.
func NewResourceOccupancyChecker(client kubernetes.Interface, cfg ResourceOccupancyConfig) OccupancyChecker {
	return checker.NewResourceOccupancyChecker(client, checker.ResourceOccupancyConfig{
		PluginNamespace:  cfg.PluginNamespace,
		ResourceNames:    cfg.ResourceNames,
		ResourcePrefixes: cfg.ResourcePrefixes,
		ExemptPodLabels:  cfg.ExemptPodLabels,
	})
}

// EnsureExcludeDeviceModesAffinity patches ds in place so every NodeSelectorTerm excludes
// nodes whose modeLabelKey is in excludedModes (e.g., [switching, vgpu, vnpu]).
func EnsureExcludeDeviceModesAffinity(ds *appsv1.DaemonSet, modeLabelKey string, excludedModes []string) bool {
	return manifests.EnsureExcludeDeviceModesAffinity(ds, modeLabelKey, excludedModes)
}
