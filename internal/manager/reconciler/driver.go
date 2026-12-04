package reconciler

import (
	"context"

	"github.com/sangfor/maas/pkg/api"
	corev1 "k8s.io/api/core/v1"
)

// ModeSwitchDriver encapsulates the vendor/stack-specific steps of transitioning a node
// between accelerator modes (e.g., NVIDIA passthrough -> Volcano vGPU, Huawei Ascend NPU
// passthrough -> vNPU, or switching back to passthrough).
//
// The generic Reconciler (SwitchEngine) orchestrates all common safety invariants—timeout
// enforcement, TOCTOU-free Cordon + occupancy check + rollback, switching label lifecycle,
// requeue polling, and final Uncordon—while delegating vendor-specific plugin teardown,
// installation, and readiness verification to the matched ModeSwitchDriver.
type ModeSwitchDriver interface {
	// Name returns a unique driver identifier (e.g. "nvidia-volcano-vgpu", "ascend-vnpu").
	Name() string
	// Vendor returns the accelerator vendor handled by this driver.
	Vendor() api.AcceleratorVendor
	// Supports reports whether this driver handles transitions from fromMode to toMode.
	// fromMode may be empty or "switching" when resuming an in-progress switch.
	Supports(fromMode, toMode api.GPUMode) bool
	// ModeLabelKey returns the Kubernetes node label key tracking virtualization mode for this vendor.
	ModeLabelKey() string
	// CurrentMode inspects node labels/resources to infer the node's current mode.
	CurrentMode(node *corev1.Node) api.GPUMode
	// DeviceInUseReason returns the termination reason reported when workloads occupy the device
	// (e.g. api.ReasonGPUInUse for NVIDIA, api.ReasonDeviceInUse for generic accelerators).
	DeviceInUseReason() string
	// ValidateRequest validates vendor-specific request fields (e.g., VGPUConfig or ModeConfig).
	ValidateRequest(req api.SwitchRequest) error

	// DetectHardware verifies before commit that the target node has matching accelerator hardware.
	DetectHardware(ctx context.Context, node *corev1.Node) (ok bool, reason, detail string)
	// CheckExternalConflict detects conflicting unmanaged device plugin pods on the node before mutating state.
	CheckExternalConflict(ctx context.Context, node *corev1.Node, req api.SwitchRequest) (conflict string, err error)
	// ValidateClusterGuards enforces cluster-wide safety preconditions (e.g. refusing delete-daemonset when other passthrough nodes remain).
	ValidateClusterGuards(ctx context.Context, node *corev1.Node, req api.SwitchRequest) (refuseReason, detail string, err error)
	// FindOccupyingPods returns sorted "namespace/podName" entries for active workloads using this vendor's devices on nodeName.
	FindOccupyingPods(ctx context.Context, nodeName string) ([]string, error)

	// DeactivateSource removes or excludes the source-mode device plugin from node.
	DeactivateSource(ctx context.Context, node *corev1.Node, req api.SwitchRequest) error
	// IsSourceActiveOnNode reports whether any source-mode plugin pod is still running/terminating on nodeName.
	IsSourceActiveOnNode(ctx context.Context, nodeName string) (active bool, detail string, err error)

	// ActivateTarget installs/reconciles the target-mode device plugin stack for node.
	ActivateTarget(ctx context.Context, node *corev1.Node, req api.SwitchRequest) error
	// IsTargetReadyOnNode verifies the target-mode plugin pod is Ready and expected node resources are advertised.
	IsTargetReadyOnNode(ctx context.Context, node *corev1.Node, req api.SwitchRequest) (ready bool, detail string, err error)
}
