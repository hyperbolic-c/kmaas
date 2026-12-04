package manager

import (
	"errors"
	"strings"
	"time"

	"github.com/sangfor/maas/internal/manager/devicestack"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/apis/maas/v1alpha1"
	"github.com/sangfor/maas/pkg/deviceplugin"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
)

// ConfigSyncMode controls how ClusterDesiredState.DeviceStack pulled from the control plane
// interacts with the cluster's maas-device-stack-config ConfigMap.
type ConfigSyncMode string

const (
	// ConfigSyncModeSyncToConfigMap validates pulled DeviceStackConfig and syncs it into
	// maas-device-stack-config ConfigMap, preserving kubectl visibility and Informer hot-reload.
	ConfigSyncModeSyncToConfigMap ConfigSyncMode = "sync-to-configmap"
	// ConfigSyncModeLocalOnly ignores pulled DeviceStackConfig and relies strictly on the
	// local maas-device-stack-config ConfigMap and built-in 7-profile defaults.
	ConfigSyncModeLocalOnly ConfigSyncMode = "local-only"
)

// FeatureToggles allows host frameworks to enable or disable individual device-plugin capabilities.
type FeatureToggles struct {
	DeviceStack          bool
	PassthroughBootstrap bool
	GPUModeSwitch        bool
	PluginUpgrade        bool
}

// AllFeatures returns FeatureToggles with every device-plugin capability enabled.
func AllFeatures() FeatureToggles {
	return FeatureToggles{
		DeviceStack:          true,
		PassthroughBootstrap: true,
		GPUModeSwitch:        true,
		PluginUpgrade:        true,
	}
}

// AnyEnabled reports whether at least one sub-feature is enabled.
func (f FeatureToggles) AnyEnabled() bool {
	return f.DeviceStack || f.PassthroughBootstrap || f.GPUModeSwitch || f.PluginUpgrade
}

// LocalDefaults provides startup default parameters used before (or in the absence of)
// control-plane desired configuration from PG.
type LocalDefaults struct {
	InstallDefaultPassthrough  bool
	PassthroughImage           string
	PassthroughRuntimeClass    string
	PassthroughNodeSelector    map[string]string
	PassthroughFailOnInitError bool

	VolcanoImage          string
	RuntimeClassName      string
	PluginUpgradeStrategy api.PluginUpgradeStrategy
	PluginMaxUnavailable  int32

	RequeueInterval time.Duration
	SwitchTimeout   time.Duration
}

// Options configures the pluggable compute-cluster ManagerModule.
type Options struct {
	ClusterID       string
	PluginNamespace string
	ConfigNamespace string
	ConfigMapName   string
	StateNamespace  string

	// KubeClient is required. Host frameworks should pass their existing client-go clientset.
	KubeClient kubernetes.Interface
	// DynamicClient is optional. When nil, DeviceStack degrades cleanly to in-memory state + ObservedSink reporting without writing CRDs.
	DynamicClient dynamic.Interface
	// PluginInformerFactory and ConfigInformerFactory are optional shared informer factories
	// provided by the host framework; if nil, ManagerModule creates minimal shared factories internally.
	PluginInformerFactory informers.SharedInformerFactory
	ConfigInformerFactory informers.SharedInformerFactory

	// DesiredSource enables periodic pull-sync of ClusterDesiredState (e.g., from PG).
	// Leave nil for purely imperative / local / HTTP-push operation.
	DesiredSource DesiredStateSource
	// ObservedSink receives coalesced status updates from all enabled features.
	ObservedSink ObservedStateSink
	// PluginStatusSink optionally handles status updates emitted by custom Plugins.
	// If nil and ObservedSink implements PluginStatusSink, it is auto-wired.
	PluginStatusSink PluginStatusSink
	// StateHydrator optionally hydrates persisted node switch statuses on startup.
	// If nil and ObservedSink or DesiredSource implements StateHydrator, it is auto-wired.
	StateHydrator StateHydrator

	SyncInterval         time.Duration
	SyncMaxBackoff       time.Duration
	ReportRetryBase      time.Duration
	ReportRetryMax       time.Duration
	ShutdownFlushTimeout time.Duration

	Features            FeatureToggles
	DeviceStackSyncMode ConfigSyncMode
	Defaults            LocalDefaults

	// Plugins registers additional custom device-plugin reconciliation mechanisms whose
	// lifecycle, config delivery (ClusterDesiredState.Extensions[p.Name()]), health reporting,
	// and coalesced status emission are managed automatically by ManagerModule.
	Plugins []Plugin
	// ComponentInstallers optionally registers custom DeviceStack component installers keyed by
	// ComponentSpec.Template name (e.g. "ascend-mindx", "custom-helm").
	ComponentInstallers map[string]ComponentInstaller
	// SwitchDrivers optionally registers custom vendor ModeSwitchDrivers (e.g., Ascend NPU -> vNPU,
	// Hygon DCU -> vDCU) that plug directly into the shared SwitchEngine alongside the built-in
	// NVIDIA passthrough -> Volcano vGPU driver.
	SwitchDrivers []ModeSwitchDriver

	Logger           deviceplugin.Logger
	GPUDetector      GPUDetector
	OccupancyChecker OccupancyChecker
	Clock            func() time.Time
}

func (o *Options) applyDefaults() error {
	if o.KubeClient == nil {
		return errors.New("manager KubeClient is required")
	}
	if strings.TrimSpace(o.PluginNamespace) == "" {
		o.PluginNamespace = manifests.DefaultPluginNamespace
	}
	if strings.TrimSpace(o.ConfigNamespace) == "" {
		o.ConfigNamespace = devicestack.DefaultConfigMapNamespace
	}
	if strings.TrimSpace(o.ConfigMapName) == "" {
		o.ConfigMapName = devicestack.DefaultConfigMapName
	}
	if strings.TrimSpace(o.StateNamespace) == "" {
		o.StateNamespace = v1alpha1.DefaultCRDNamespace
	}
	if o.DeviceStackSyncMode == "" {
		o.DeviceStackSyncMode = ConfigSyncModeSyncToConfigMap
	}
	if o.SyncInterval <= 0 {
		o.SyncInterval = 10 * time.Second
	}
	if o.SyncMaxBackoff <= 0 {
		o.SyncMaxBackoff = 60 * time.Second
	}
	if o.ReportRetryBase <= 0 {
		o.ReportRetryBase = 500 * time.Millisecond
	}
	if o.ReportRetryMax <= 0 {
		o.ReportRetryMax = 15 * time.Second
	}
	if o.ShutdownFlushTimeout <= 0 {
		o.ShutdownFlushTimeout = 5 * time.Second
	}
	if strings.TrimSpace(o.Defaults.PassthroughImage) == "" {
		o.Defaults.PassthroughImage = manifests.DefaultPassthroughImage
	}
	if strings.TrimSpace(o.Defaults.PassthroughRuntimeClass) == "" {
		o.Defaults.PassthroughRuntimeClass = o.Defaults.RuntimeClassName
	}
	if strings.TrimSpace(o.Defaults.VolcanoImage) == "" {
		o.Defaults.VolcanoImage = manifests.DefaultVolcanoImage
	}
	if o.Defaults.PluginUpgradeStrategy == "" {
		o.Defaults.PluginUpgradeStrategy = api.PluginUpgradeStrategyRolling
	}
	if o.Defaults.PluginMaxUnavailable <= 0 {
		o.Defaults.PluginMaxUnavailable = 1
	}
	if o.Defaults.RequeueInterval <= 0 {
		o.Defaults.RequeueInterval = 3 * time.Second
	}
	if o.Defaults.SwitchTimeout <= 0 {
		o.Defaults.SwitchTimeout = 10 * time.Minute
	}
	if !o.Features.AnyEnabled() && len(o.Plugins) == 0 {
		o.Features = AllFeatures()
	}
	if o.ObservedSink == nil {
		o.ObservedSink = NopObservedStateSink{}
	}
	if o.PluginStatusSink == nil {
		if ps, ok := o.ObservedSink.(PluginStatusSink); ok {
			o.PluginStatusSink = ps
		}
	}
	if o.StateHydrator == nil {
		if h, ok := o.ObservedSink.(StateHydrator); ok {
			o.StateHydrator = h
		} else if h, ok := o.DesiredSource.(StateHydrator); ok {
			o.StateHydrator = h
		}
	}
	o.Logger = deviceplugin.EnsureLogger(o.Logger, "[device-plugin-manager]")
	if o.Clock == nil {
		o.Clock = func() time.Time { return time.Now().UTC() }
	}
	return nil
}
