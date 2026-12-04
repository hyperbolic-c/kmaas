package manager

import (
	"context"
	"encoding/json"
	"time"

	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/apis/maas/v1alpha1"
	"github.com/sangfor/maas/pkg/deviceplugin"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
)

// PluginStatusSink is an optional extension interface that ObservedStateSink implementations
// (or host PG adapters) may implement to persist generic status records emitted by custom Plugins
// without breaking the core ObservedStateSink interface when new plugins are added.
type PluginStatusSink interface {
	ReportPluginStatus(ctx context.Context, record api.PluginStatusRecord) error
}

// StatusEmitter allows any registered Plugin to emit coalesced status snapshots to the
// control plane / PG without managing its own retry goroutines or shutdown flush.
type StatusEmitter interface {
	Emit(pluginName, entityKey string, payload any) error
	EmitRaw(pluginName, entityKey string, payload json.RawMessage)
}

// PluginRuntime provides shared compute-cluster dependencies to registered Plugins.
type PluginRuntime struct {
	ClusterID             string
	PluginNamespace       string
	ConfigNamespace       string
	StateNamespace        string
	KubeClient            kubernetes.Interface
	DynamicClient         dynamic.Interface
	PluginInformerFactory informers.SharedInformerFactory
	ConfigInformerFactory informers.SharedInformerFactory
	StatusEmitter         StatusEmitter
	Logger                deviceplugin.Logger
	Clock                 func() time.Time
}

// Plugin is the unified extension contract for plugging any new device-plugin reconciliation
// or installation mechanism into ManagerModule without modifying ManagerModule, SyncLoop,
// coalescingReporter, or host PG adapters.
type Plugin interface {
	// Name returns the unique plugin identifier (also used as key in ClusterDesiredState.Extensions).
	Name() string
	// Init receives shared cluster runtime dependencies before Start is called.
	Init(rt PluginRuntime) error
	// Start runs the plugin's background reconciliation loop until ctx is cancelled.
	Start(ctx context.Context) error
	// ApplyConfig delivers the latest JSON desired configuration from ClusterDesiredState.Extensions[Name()].
	ApplyConfig(ctx context.Context, rawSpec json.RawMessage) error
	// Ready reports whether this plugin has completed startup cache sync.
	Ready() bool
	// Health returns this plugin's live health snapshot.
	Health() deviceplugin.ComponentHealth
}

// HardwareAwarePlugin is an optional interface a Plugin may implement to receive node hardware
// reports ingested via ManagerModule.IngestHardwareReport (from maas-agent or host heartbeat channel).
type HardwareAwarePlugin interface {
	OnHardwareReport(ctx context.Context, report api.NodeHardwareReport) error
}

// ComponentInstaller is an optional per-template installer extension for the DeviceStack feature.
// Registering an installer under templateName allows profiles with `template: <templateName>`
// to execute custom installation/reconciliation logic (e.g., multi-resource stacks, CRDs, Helm).
type ComponentInstaller interface {
	Reconcile(
		ctx context.Context,
		node *corev1.Node,
		profileName string,
		comp api.ComponentSpec,
		now metav1.Time,
	) (v1alpha1.ComponentState, bool, error)
}
