package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	// NodeGPUModeLabel tracks the GPU virtualization mode managed by MaaS on an NVIDIA node.
	NodeGPUModeLabel = "maas.sangfor.com/gpu-mode"
	// NodeDeviceModeLabelPrefix prefixes vendor-scoped device mode labels for non-NVIDIA accelerators
	// (e.g., "maas.sangfor.com/device-mode-ascend") so heterogeneous nodes never collide.
	NodeDeviceModeLabelPrefix = "maas.sangfor.com/device-mode-"

	// DefaultOperatingMode is the default Volcano vGPU operating mode.
	DefaultOperatingMode = "hami-core"
	// DefaultDeviceSplitCount is the default vGPU split count per physical GPU.
	DefaultDeviceSplitCount = 10
	// DefaultDeviceMemoryScaling is the default memory oversubscription factor.
	DefaultDeviceMemoryScaling = 1.0
	// DefaultDeviceCoreScaling is the default core scaling factor.
	DefaultDeviceCoreScaling = 1.0
	// DefaultMIGStrategy is the default MIG strategy when using hami-core.
	DefaultMIGStrategy = "none"
)

// NodeDeviceModeLabel returns the canonical Kubernetes node label key tracking virtualization mode
// for vendor. NVIDIA uses the legacy "maas.sangfor.com/gpu-mode" for full backward compatibility;
// other vendors use "maas.sangfor.com/device-mode-<vendor>".
func NodeDeviceModeLabel(vendor AcceleratorVendor) string {
	v := strings.TrimSpace(string(vendor))
	if v == "" || AcceleratorVendor(v) == VendorNVIDIA {
		return NodeGPUModeLabel
	}
	return NodeDeviceModeLabelPrefix + v
}

// GPUMode represents the accelerator allocation/virtualization mode of a Kubernetes node.
type GPUMode string

const (
	GPUModePassthrough GPUMode = "passthrough"
	GPUModeVGPU        GPUMode = "vgpu"
	GPUModeVNPU        GPUMode = "vnpu"
	GPUModeSwitching   GPUMode = "switching"
)

// IsVirtualized reports whether m represents a virtualized/shared accelerator mode (e.g., vgpu, vnpu).
func (m GPUMode) IsVirtualized() bool {
	s := strings.TrimSpace(string(m))
	return s != "" && GPUMode(s) != GPUModePassthrough && GPUMode(s) != GPUModeSwitching
}

// UninstallStrategy defines how the old passthrough device plugin is removed.
type UninstallStrategy string

const (
	// UninstallStrategyNodeScoped excludes the target node via DaemonSet nodeAffinity
	// so other passthrough nodes in the same cluster keep running undisturbed.
	UninstallStrategyNodeScoped UninstallStrategy = "node-scoped"
	// UninstallStrategyDeleteDaemonSet deletes the legacy passthrough DaemonSet directly
	// when no other passthrough NVIDIA nodes remain in the cluster.
	UninstallStrategyDeleteDaemonSet UninstallStrategy = "delete-daemonset"
)

// SwitchPhase represents the current reconciliation stage of a GPU mode switch task.
type SwitchPhase string

const (
	PhasePending               SwitchPhase = "Pending"
	PhaseChecking              SwitchPhase = "Checking"
	PhaseUninstallingOldPlugin SwitchPhase = "UninstallingOldPlugin"
	PhaseInstallingNewPlugin   SwitchPhase = "InstallingNewPlugin"
	PhaseVerifying             SwitchPhase = "Verifying"
	PhaseSucceeded             SwitchPhase = "Succeeded"
	PhaseTerminated            SwitchPhase = "Terminated"
	PhaseFailed                SwitchPhase = "Failed"
)

// IsValid reports whether p is a recognized SwitchPhase.
func (p SwitchPhase) IsValid() bool {
	switch p {
	case PhasePending,
		PhaseChecking,
		PhaseUninstallingOldPlugin,
		PhaseInstallingNewPlugin,
		PhaseVerifying,
		PhaseSucceeded,
		PhaseTerminated,
		PhaseFailed:
		return true
	default:
		return false
	}
}

// IsTerminal reports whether the phase represents a finished task state.
func (p SwitchPhase) IsTerminal() bool {
	switch p {
	case PhaseSucceeded, PhaseTerminated, PhaseFailed:
		return true
	default:
		return false
	}
}

const (
	ReasonNonNvidiaGPU          = "NonNvidiaGPU"
	ReasonHardwareMismatch      = "HardwareMismatch"
	ReasonGPUInUse              = "GPUInUse"
	ReasonDeviceInUse           = "DeviceInUse"
	ReasonExternalPluginManaged = "ExternalPluginManaged"
	ReasonUnsupportedTransition = "UnsupportedTransition"
	ReasonNodeNotFound          = "NodeNotFound"
	ReasonAlreadyInTargetMode   = "AlreadyInTargetMode"
	ReasonSwitchSucceeded       = "SwitchSucceeded"
	ReasonSwitchTimeout         = "SwitchTimeout"
	ReasonReconcileError        = "ReconcileError"
	ReasonDispatchFailed        = "DispatchFailed"
)

// VGPUConfig holds optional per-node volcano-vgpu-device-plugin parameters.
type VGPUConfig struct {
	OperatingMode       string  `json:"operatingMode,omitempty"`
	DeviceSplitCount    int     `json:"deviceSplitCount,omitempty"`
	DeviceMemoryScaling float64 `json:"deviceMemoryScaling,omitempty"`
	DeviceCoreScaling   float64 `json:"deviceCoreScaling,omitempty"`
	MIGStrategy         string  `json:"migStrategy,omitempty"`
}

// SwitchRequest represents a desired accelerator mode transition for a single node
// (e.g., NVIDIA passthrough -> vgpu, Ascend NPU passthrough -> vnpu).
type SwitchRequest struct {
	TaskID             string            `json:"taskId,omitempty"`
	ClusterID          string            `json:"clusterId,omitempty"`
	NodeName           string            `json:"nodeName"`
	Vendor             AcceleratorVendor `json:"vendor,omitempty"`
	TargetMode         GPUMode           `json:"targetMode"`
	UninstallStrategy  UninstallStrategy `json:"uninstallStrategy,omitempty"`
	CordonDuringSwitch *bool             `json:"cordonDuringSwitch,omitempty"`
	VGPUConfig         *VGPUConfig       `json:"vgpuConfig,omitempty"`
	// ModeConfig carries vendor-specific virtualization parameters (e.g., Ascend vNPU template)
	// parsed and validated by the registered ModeSwitchDriver.
	ModeConfig json.RawMessage `json:"modeConfig,omitempty"`
}

// EffectiveVendor returns the target accelerator vendor, defaulting to nvidia for backward compatibility.
func (r SwitchRequest) EffectiveVendor() AcceleratorVendor {
	v := strings.TrimSpace(string(r.Vendor))
	if v == "" {
		return VendorNVIDIA
	}
	return AcceleratorVendor(v)
}

// Validate checks that the switch request is well-formed and supported.
func (r SwitchRequest) Validate() error {
	if strings.TrimSpace(r.NodeName) == "" {
		return errors.New("nodeName is required")
	}

	vendor := r.EffectiveVendor()
	if errs := validation.IsValidLabelValue(string(vendor)); len(errs) > 0 {
		return fmt.Errorf("invalid vendor %q: %s", vendor, strings.Join(errs, "; "))
	}

	if vendor == VendorNVIDIA {
		switch r.TargetMode {
		case GPUModeVGPU:
		case GPUModePassthrough:
			return errors.New("only switching to vgpu is currently supported; switching back to passthrough is not enabled")
		default:
			return fmt.Errorf("invalid targetMode %q: must be %q", r.TargetMode, GPUModeVGPU)
		}
	} else {
		tm := strings.TrimSpace(string(r.TargetMode))
		if tm == "" || GPUMode(tm) == GPUModeSwitching {
			return fmt.Errorf("invalid targetMode %q for vendor %q", r.TargetMode, vendor)
		}
		if errs := validation.IsValidLabelValue(tm); len(errs) > 0 {
			return fmt.Errorf("invalid targetMode %q: %s", tm, strings.Join(errs, "; "))
		}
	}

	switch r.EffectiveUninstallStrategy() {
	case UninstallStrategyNodeScoped, UninstallStrategyDeleteDaemonSet:
	default:
		return fmt.Errorf("invalid uninstallStrategy %q", r.UninstallStrategy)
	}

	if len(r.ModeConfig) > 0 && !json.Valid(r.ModeConfig) {
		return errors.New("modeConfig must be valid JSON")
	}

	if r.VGPUConfig != nil {
		if r.VGPUConfig.OperatingMode != "" &&
			r.VGPUConfig.OperatingMode != "hami-core" &&
			r.VGPUConfig.OperatingMode != "mig" {
			return fmt.Errorf("invalid vgpuConfig.operatingMode %q: must be hami-core or mig", r.VGPUConfig.OperatingMode)
		}
		if r.VGPUConfig.MIGStrategy != "" &&
			r.VGPUConfig.MIGStrategy != "none" &&
			r.VGPUConfig.MIGStrategy != "single" &&
			r.VGPUConfig.MIGStrategy != "mixed" {
			return fmt.Errorf("invalid vgpuConfig.migStrategy %q: must be none, single, or mixed", r.VGPUConfig.MIGStrategy)
		}
		if r.VGPUConfig.DeviceSplitCount < 0 {
			return errors.New("vgpuConfig.deviceSplitCount must be non-negative")
		}
		if math.IsNaN(r.VGPUConfig.DeviceMemoryScaling) || math.IsInf(r.VGPUConfig.DeviceMemoryScaling, 0) || r.VGPUConfig.DeviceMemoryScaling < 0 {
			return errors.New("vgpuConfig.deviceMemoryScaling must be a finite non-negative number")
		}
		if math.IsNaN(r.VGPUConfig.DeviceCoreScaling) || math.IsInf(r.VGPUConfig.DeviceCoreScaling, 0) || r.VGPUConfig.DeviceCoreScaling < 0 {
			return errors.New("vgpuConfig.deviceCoreScaling must be a finite non-negative number")
		}
	}

	return nil
}

// EffectiveUninstallStrategy returns the configured strategy or the default node-scoped strategy.
func (r SwitchRequest) EffectiveUninstallStrategy() UninstallStrategy {
	if r.UninstallStrategy == "" {
		return UninstallStrategyNodeScoped
	}
	return r.UninstallStrategy
}

// ShouldCordonDuringSwitch reports whether the node should be temporarily cordoned during the switch.
func (r SwitchRequest) ShouldCordonDuringSwitch() bool {
	if r.CordonDuringSwitch == nil {
		return true
	}
	return *r.CordonDuringSwitch
}

// EffectiveVGPUConfig returns a VGPUConfig with zero-valued fields populated by defaults.
func (r SwitchRequest) EffectiveVGPUConfig() VGPUConfig {
	cfg := VGPUConfig{
		OperatingMode:       DefaultOperatingMode,
		DeviceSplitCount:    DefaultDeviceSplitCount,
		DeviceMemoryScaling: DefaultDeviceMemoryScaling,
		DeviceCoreScaling:   DefaultDeviceCoreScaling,
		MIGStrategy:         DefaultMIGStrategy,
	}
	if r.VGPUConfig == nil {
		return cfg
	}
	if r.VGPUConfig.OperatingMode != "" {
		cfg.OperatingMode = r.VGPUConfig.OperatingMode
	}
	if r.VGPUConfig.DeviceSplitCount > 0 {
		cfg.DeviceSplitCount = r.VGPUConfig.DeviceSplitCount
	}
	if r.VGPUConfig.DeviceMemoryScaling > 0 {
		cfg.DeviceMemoryScaling = r.VGPUConfig.DeviceMemoryScaling
	}
	if r.VGPUConfig.DeviceCoreScaling > 0 {
		cfg.DeviceCoreScaling = r.VGPUConfig.DeviceCoreScaling
	}
	if r.VGPUConfig.MIGStrategy != "" {
		cfg.MIGStrategy = r.VGPUConfig.MIGStrategy
	}
	return cfg
}

// SwitchStatus captures the live or terminal status of a node GPU mode switch task.
type SwitchStatus struct {
	TaskID        string      `json:"taskId,omitempty"`
	ClusterID     string      `json:"clusterId,omitempty"`
	NodeName      string      `json:"nodeName"`
	CurrentMode   GPUMode     `json:"currentMode,omitempty"`
	TargetMode    GPUMode     `json:"targetMode"`
	Phase         SwitchPhase `json:"phase"`
	Reason        string      `json:"reason,omitempty"`
	Message       string      `json:"message,omitempty"`
	OccupyingPods []string    `json:"occupyingPods,omitempty"`
	UpdatedAt     time.Time   `json:"updatedAt"`
}

// ClusterRegistration describes a compute cluster's maas-manager endpoint managed by maas-controller.
type ClusterRegistration struct {
	ClusterID  string `json:"clusterId"`
	ManagerURL string `json:"managerUrl"`
	AuthToken  string `json:"authToken,omitempty"`
}

// Validate checks that the cluster registration has a valid ID and clean HTTP(S) manager URL.
func (c ClusterRegistration) Validate() error {
	if strings.TrimSpace(c.ClusterID) == "" {
		return errors.New("clusterId is required")
	}
	if strings.TrimSpace(c.ManagerURL) == "" {
		return errors.New("managerUrl is required")
	}
	parsed, err := url.Parse(c.ManagerURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return fmt.Errorf("invalid managerUrl %q: must be a valid http or https URL", c.ManagerURL)
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return fmt.Errorf("invalid managerUrl %q: must not include userinfo, query, or fragment", c.ManagerURL)
	}
	return nil
}

// PluginUpgradeStrategy controls how volcano-device-plugin DaemonSet updates roll out across nodes.
type PluginUpgradeStrategy string

const (
	// PluginUpgradeStrategyRolling uses DaemonSet RollingUpdate (maxUnavailable=1) together
	// with atomic libvgpu.so replacement so running vLLM workloads continue uninterrupted.
	PluginUpgradeStrategyRolling PluginUpgradeStrategy = "rolling"
	// PluginUpgradeStrategyOnDeleteIdle sets UpdateStrategy=OnDelete and only recreates
	// outdated plugin pods on nodes with zero active GPU workloads, deferring busy nodes.
	PluginUpgradeStrategyOnDeleteIdle PluginUpgradeStrategy = "on-delete-idle"
)

// PluginUpgradePhase represents the rollout state of the managed device plugin DaemonSet.
type PluginUpgradePhase string

const (
	PluginPhaseNotInstalled        PluginUpgradePhase = "NotInstalled"
	PluginPhaseUpToDate            PluginUpgradePhase = "UpToDate"
	PluginPhaseUpgrading           PluginUpgradePhase = "Upgrading"
	PluginPhaseWaitingForIdleNodes PluginUpgradePhase = "WaitingForIdleNodes"
	PluginPhaseFailed              PluginUpgradePhase = "Failed"
)

// IsValid reports whether p is a recognized PluginUpgradePhase.
func (p PluginUpgradePhase) IsValid() bool {
	switch p {
	case PluginPhaseNotInstalled,
		PluginPhaseUpToDate,
		PluginPhaseUpgrading,
		PluginPhaseWaitingForIdleNodes,
		PluginPhaseFailed:
		return true
	default:
		return false
	}
}

// PluginUpgradeSpec defines the desired version and rollout strategy for volcano-device-plugin.
type PluginUpgradeSpec struct {
	ClusterID      string                `json:"clusterId,omitempty"`
	Image          string                `json:"image"`
	Strategy       PluginUpgradeStrategy `json:"strategy,omitempty"`
	MaxUnavailable int32                 `json:"maxUnavailable,omitempty"`
}

// Validate checks that the plugin upgrade spec is valid.
func (s PluginUpgradeSpec) Validate() error {
	if strings.TrimSpace(s.Image) == "" {
		return errors.New("image is required")
	}
	switch s.EffectiveStrategy() {
	case PluginUpgradeStrategyRolling, PluginUpgradeStrategyOnDeleteIdle:
	default:
		return fmt.Errorf("invalid strategy %q: must be %q or %q",
			s.Strategy, PluginUpgradeStrategyRolling, PluginUpgradeStrategyOnDeleteIdle)
	}
	if s.MaxUnavailable < 0 {
		return errors.New("maxUnavailable must be non-negative")
	}
	return nil
}

// EffectiveStrategy returns the configured strategy or default rolling strategy.
func (s PluginUpgradeSpec) EffectiveStrategy() PluginUpgradeStrategy {
	if s.Strategy == "" {
		return PluginUpgradeStrategyRolling
	}
	return s.Strategy
}

// EffectiveMaxUnavailable returns the configured maxUnavailable or default 1.
func (s PluginUpgradeSpec) EffectiveMaxUnavailable() int32 {
	if s.MaxUnavailable <= 0 {
		return 1
	}
	return s.MaxUnavailable
}

// PluginUpgradeStatus captures live rollout status of the managed volcano-device-plugin DaemonSet.
type PluginUpgradeStatus struct {
	ClusterID         string                `json:"clusterId,omitempty"`
	DesiredImage      string                `json:"desiredImage"`
	Strategy          PluginUpgradeStrategy `json:"strategy"`
	Phase             PluginUpgradePhase    `json:"phase"`
	DesiredNodes      int32                 `json:"desiredNodes"`
	UpdatedNodes      int32                 `json:"updatedNodes"`
	ReadyNodes        int32                 `json:"readyNodes"`
	DeferredBusyNodes []string              `json:"deferredBusyNodes,omitempty"`
	Message           string                `json:"message,omitempty"`
	UpdatedAt         time.Time             `json:"updatedAt"`
}

// PassthroughBootstrapPhase represents the cluster bootstrap state of the default
// NVIDIA passthrough device plugin managed by maas-manager.
type PassthroughBootstrapPhase string

const (
	PassthroughPhasePending        PassthroughBootstrapPhase = "Pending"
	PassthroughPhaseInstalling     PassthroughBootstrapPhase = "Installing"
	PassthroughPhaseReady          PassthroughBootstrapPhase = "Ready"
	PassthroughPhaseAlreadyPresent PassthroughBootstrapPhase = "AlreadyPresent"
	PassthroughPhaseSkipped        PassthroughBootstrapPhase = "Skipped"
	PassthroughPhaseDisabled       PassthroughBootstrapPhase = "Disabled"
	PassthroughPhaseFailed         PassthroughBootstrapPhase = "Failed"
)

// IsValid reports whether p is a recognized PassthroughBootstrapPhase.
func (p PassthroughBootstrapPhase) IsValid() bool {
	switch p {
	case PassthroughPhasePending,
		PassthroughPhaseInstalling,
		PassthroughPhaseReady,
		PassthroughPhaseAlreadyPresent,
		PassthroughPhaseSkipped,
		PassthroughPhaseDisabled,
		PassthroughPhaseFailed:
		return true
	default:
		return false
	}
}

// IsSettled reports whether bootstrap initialization has reached a stable final state
// and no longer needs to create or poll the default passthrough DaemonSet.
func (p PassthroughBootstrapPhase) IsSettled() bool {
	switch p {
	case PassthroughPhaseReady,
		PassthroughPhaseAlreadyPresent,
		PassthroughPhaseSkipped,
		PassthroughPhaseDisabled:
		return true
	default:
		return false
	}
}

const (
	ReasonPassthroughInstalled      = "Installed"
	ReasonPassthroughAlreadyPresent = "AlreadyPresent"
	ReasonWaitingForTargetNodes     = "WaitingForTargetNodes"
	ReasonWaitingForGPUResources    = "WaitingForGPUResources"
	ReasonExternalPluginDetected    = "ExternalPluginDetected"
	ReasonVGPUOnlyCluster           = "VGPUOnlyCluster"
	ReasonBootstrapDisabled         = "Disabled"
	ReasonBootstrapError            = "InstallError"
)

// PassthroughBootstrapStatus captures the initialization state of the default
// NVIDIA passthrough device plugin in a compute cluster.
type PassthroughBootstrapStatus struct {
	ClusterID     string                    `json:"clusterId,omitempty"`
	InstanceID    string                    `json:"instanceId,omitempty"`
	Sequence      uint64                    `json:"sequence,omitempty"`
	DaemonSetName string                    `json:"daemonSetName,omitempty"`
	Namespace     string                    `json:"namespace,omitempty"`
	Image         string                    `json:"image,omitempty"`
	ManagedByMaas bool                      `json:"managedByMaas"`
	Phase         PassthroughBootstrapPhase `json:"phase"`
	Reason        string                    `json:"reason,omitempty"`
	DesiredNodes  int32                     `json:"desiredNodes"`
	ReadyNodes    int32                     `json:"readyNodes"`
	Message       string                    `json:"message,omitempty"`
	UpdatedAt     time.Time                 `json:"updatedAt"`
}
