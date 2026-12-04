package manager

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sangfor/maas/internal/manager/bootstrap"
	"github.com/sangfor/maas/internal/manager/devicestack"
	"github.com/sangfor/maas/internal/manager/reconciler"
	"github.com/sangfor/maas/internal/manager/upgrader"
	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/apis/maas/v1alpha1"
	"github.com/sangfor/maas/pkg/deviceplugin"
	"k8s.io/client-go/informers"
)

// ErrFeatureDisabled indicates that an operation targets a sub-feature disabled in Options.Features.
var ErrFeatureDisabled = errors.New("device-plugin feature is disabled")

var reservedPluginNames = map[string]struct{}{
	"deviceStack":          {},
	"passthroughBootstrap": {},
	"gpuModeSwitch":        {},
	"pluginUpgrade":        {},
	"pullSync":             {},
	"statusReporter":       {},
}

// Module is the unified, pluggable compute-cluster manager module that coordinates:
//   - Built-in features: heterogeneous DeviceStack, NVIDIA Passthrough Bootstrap,
//     NVIDIA -> Volcano vGPU Switch, Zero-downtime Volcano Plugin Upgrade
//   - Custom registered Plugins (via Options.Plugins) with shared runtime, lifecycle,
//     extension config routing, hardware report fan-out, and coalesced status emission
//   - Cross-cluster periodic DesiredState pull-sync and coalesced ObservedState reporting
type Module struct {
	opts          Options
	passthroughMu *sync.Mutex

	reporter *coalescingReporter
	syncer   *syncLoop

	switchWorker    *reconciler.Worker
	upgradeCtrl     *upgrader.Controller
	bootstrapRunner *bootstrap.Runner
	deviceStackCtrl *devicestack.Controller
	plugins         []Plugin
	pluginsByName   map[string]Plugin

	started atomic.Bool
	runDone chan struct{}

	hydrateMu sync.Mutex
	hydrated  bool

	applyMu             sync.Mutex
	lastBootstrapSpec   *api.PassthroughBootstrapSpec
	lastUpgradeSpec     *api.PluginUpgradeSpec
	lastDeviceStackHash string
	lastPluginCfgHashes map[string]string
}

// NewModule validates opts and wires all enabled sub-features and registered custom Plugins.
func NewModule(opts Options) (*Module, error) {
	if err := opts.applyDefaults(); err != nil {
		return nil, err
	}

	initialUpgradeSpec := api.PluginUpgradeSpec{
		ClusterID:      opts.ClusterID,
		Image:          opts.Defaults.VolcanoImage,
		Strategy:       opts.Defaults.PluginUpgradeStrategy,
		MaxUnavailable: opts.Defaults.PluginMaxUnavailable,
	}
	if opts.Features.PluginUpgrade {
		if err := initialUpgradeSpec.Validate(); err != nil {
			return nil, fmt.Errorf("invalid default plugin upgrade configuration: %w", err)
		}
	}

	m := &Module{
		opts:          opts,
		passthroughMu: &sync.Mutex{},
		reporter: newCoalescingReporter(
			opts.ClusterID,
			opts.ObservedSink,
			opts.PluginStatusSink,
			opts.Logger,
			opts.Clock,
			opts.ReportRetryBase,
			opts.ReportRetryMax,
			opts.ShutdownFlushTimeout,
		),
		pluginsByName:       make(map[string]Plugin, len(opts.Plugins)),
		runDone:             make(chan struct{}),
		lastPluginCfgHashes: make(map[string]string),
	}

	// Build shared informer factories when not injected by the host framework.
	pluginFactory := opts.PluginInformerFactory
	if pluginFactory == nil && (opts.Features.PluginUpgrade || len(opts.Plugins) > 0) {
		pluginFactory = informers.NewSharedInformerFactoryWithOptions(
			opts.KubeClient,
			30*time.Second,
			informers.WithNamespace(opts.PluginNamespace),
		)
	}
	configFactory := opts.ConfigInformerFactory
	if configFactory == nil && (opts.Features.DeviceStack || len(opts.Plugins) > 0) {
		if pluginFactory != nil && opts.ConfigNamespace == opts.PluginNamespace {
			configFactory = pluginFactory
		} else {
			configFactory = informers.NewSharedInformerFactoryWithOptions(
				opts.KubeClient,
				60*time.Second,
				informers.WithNamespace(opts.ConfigNamespace),
			)
		}
	}

	if opts.Features.GPUModeSwitch {
		var switchDrivers []reconciler.ModeSwitchDriver
		for _, d := range opts.SwitchDrivers {
			if d != nil {
				switchDrivers = append(switchDrivers, d)
			}
		}
		rec := reconciler.New(opts.KubeClient, reconciler.Config{
			Namespace:        opts.PluginNamespace,
			VolcanoImage:     opts.Defaults.VolcanoImage,
			RuntimeClassName: opts.Defaults.RuntimeClassName,
			RequeueInterval:  opts.Defaults.RequeueInterval,
			SwitchTimeout:    opts.Defaults.SwitchTimeout,
			PassthroughMu:    m.passthroughMu,
			GPUDetector:      opts.GPUDetector,
			Occupancy:        opts.OccupancyChecker,
			SwitchDrivers:    switchDrivers,
			Clock:            opts.Clock,
		})
		worker := reconciler.NewWorker(rec, func(_ context.Context, st api.SwitchStatus) {
			if st.ClusterID == "" {
				st.ClusterID = opts.ClusterID
			}
			m.reporter.EnqueueSwitch(st)
		})
		worker.SetLogger(opts.Logger)
		m.switchWorker = worker
	}

	if opts.Features.PluginUpgrade {
		pluginUpgrader := upgrader.New(opts.KubeClient, upgrader.Config{
			ClusterID:       opts.ClusterID,
			Namespace:       opts.PluginNamespace,
			RequeueInterval: opts.Defaults.RequeueInterval,
			Occupancy:       opts.OccupancyChecker,
			Clock:           opts.Clock,
		})
		upgradeCtrl := upgrader.NewController(opts.KubeClient, pluginUpgrader, opts.PluginNamespace, initialUpgradeSpec, func(_ context.Context, st api.PluginUpgradeStatus) {
			if st.ClusterID == "" {
				st.ClusterID = opts.ClusterID
			}
			m.reporter.EnqueueUpgrade(st)
		})
		upgradeCtrl.SetLogger(opts.Logger)
		upgradeCtrl.SetInformerFactory(pluginFactory)
		m.upgradeCtrl = upgradeCtrl
	}

	if opts.Features.PassthroughBootstrap {
		bs := bootstrap.New(opts.KubeClient, bootstrap.Config{
			ClusterID:        opts.ClusterID,
			Enabled:          opts.Defaults.InstallDefaultPassthrough,
			Namespace:        opts.PluginNamespace,
			Image:            opts.Defaults.PassthroughImage,
			RuntimeClassName: opts.Defaults.PassthroughRuntimeClass,
			NodeSelector:     opts.Defaults.PassthroughNodeSelector,
			FailOnInitError:  opts.Defaults.PassthroughFailOnInitError,
			RequeueInterval:  opts.Defaults.RequeueInterval,
			PassthroughMu:    m.passthroughMu,
			GPUDetector:      opts.GPUDetector,
			Clock:            opts.Clock,
		})
		runner := bootstrap.NewRunner(bs, func(_ context.Context, st api.PassthroughBootstrapStatus) error {
			if st.ClusterID == "" {
				st.ClusterID = opts.ClusterID
			}
			opts.Logger.Infof("passthrough bootstrap status: seq=%d phase=%s reason=%s managed=%v message=%q",
				st.Sequence, st.Phase, st.Reason, st.ManagedByMaas, st.Message)
			m.reporter.EnqueueBootstrap(st)
			return nil
		})
		runner.SetLogger(opts.Logger)
		m.bootstrapRunner = runner
	}

	if opts.Features.DeviceStack {
		allowNvidia := opts.Defaults.InstallDefaultPassthrough
		var stateClient devicestack.StateClient
		if opts.DynamicClient != nil {
			stateClient = devicestack.NewDynamicStateClient(opts.DynamicClient, opts.StateNamespace)
		}
		var installers map[string]devicestack.ComponentInstaller
		if len(opts.ComponentInstallers) > 0 {
			installers = make(map[string]devicestack.ComponentInstaller, len(opts.ComponentInstallers))
			for k, v := range opts.ComponentInstallers {
				if strings.TrimSpace(k) != "" && v != nil {
					installers[strings.TrimSpace(k)] = v
				}
			}
		}
		dsRec := devicestack.NewReconciler(opts.KubeClient, stateClient, devicestack.Config{
			ClusterID:                     opts.ClusterID,
			ConfigNamespace:               opts.ConfigNamespace,
			ConfigMapName:                 opts.ConfigMapName,
			StateNamespace:                opts.StateNamespace,
			PluginNamespace:               opts.PluginNamespace,
			NvidiaImage:                   opts.Defaults.PassthroughImage,
			NvidiaRuntimeClass:            opts.Defaults.PassthroughRuntimeClass,
			AllowNvidiaPassthroughInstall: &allowNvidia,
			PassthroughNodeSelector:       opts.Defaults.PassthroughNodeSelector,
			PassthroughFailOnInitError:    opts.Defaults.PassthroughFailOnInitError,
			PassthroughMu:                 m.passthroughMu,
			ComponentInstallers:           installers,
			RequeueInterval:               opts.Defaults.RequeueInterval,
			Clock:                         opts.Clock,
		})
		dsCtrl := devicestack.NewController(opts.KubeClient, dsRec)
		dsCtrl.SetLogger(opts.Logger)
		dsCtrl.SetInformerFactory(configFactory)
		dsCtrl.SetOnStateChange(func(_ context.Context, st api.NodeDeviceStackStatus) {
			if st.ClusterID == "" {
				st.ClusterID = opts.ClusterID
			}
			m.reporter.EnqueueDeviceStack(st)
		})
		m.deviceStackCtrl = dsCtrl
	}

	// Validate and initialize registered custom reconciliation Plugins.
	pluginRT := PluginRuntime{
		ClusterID:             opts.ClusterID,
		PluginNamespace:       opts.PluginNamespace,
		ConfigNamespace:       opts.ConfigNamespace,
		StateNamespace:        opts.StateNamespace,
		KubeClient:            opts.KubeClient,
		DynamicClient:         opts.DynamicClient,
		PluginInformerFactory: pluginFactory,
		ConfigInformerFactory: configFactory,
		StatusEmitter:         m.reporter,
		Logger:                opts.Logger,
		Clock:                 opts.Clock,
	}
	for _, p := range opts.Plugins {
		if p == nil {
			continue
		}
		name := strings.TrimSpace(p.Name())
		if name == "" {
			return nil, errors.New("registered plugin must have a non-empty Name()")
		}
		if _, reserved := reservedPluginNames[name]; reserved {
			return nil, fmt.Errorf("plugin name %q is reserved by a built-in component", name)
		}
		if _, dup := m.pluginsByName[name]; dup {
			return nil, fmt.Errorf("duplicate registered plugin name %q", name)
		}
		if err := p.Init(pluginRT); err != nil {
			return nil, fmt.Errorf("init plugin %q: %w", name, err)
		}
		m.plugins = append(m.plugins, p)
		m.pluginsByName[name] = p
	}

	if opts.DesiredSource != nil {
		m.syncer = newSyncLoop(m)
	}

	return m, nil
}

// Name returns the stable module identifier.
func (m *Module) Name() string {
	return "device-plugin-manager"
}

// Hydrate loads persisted node switch statuses via StateHydrator once on startup so
// historical terminal TaskIDs are never re-triggered. It is safe to call repeatedly
// and runs automatically both in Start(ctx) and lazily in ApplyDesiredState(ctx, desired),
// supporting host frameworks that run their own PG pull loop without DesiredSource.
func (m *Module) Hydrate(ctx context.Context) error {
	m.hydrateMu.Lock()
	defer m.hydrateMu.Unlock()
	if m.hydrated {
		return nil
	}
	if m.opts.StateHydrator != nil && m.switchWorker != nil {
		statuses, err := m.opts.StateHydrator.LoadNodeSwitchStatuses(ctx, m.opts.ClusterID)
		if err != nil {
			return err
		}
		m.switchWorker.HydrateStatuses(statuses)
	}
	m.hydrated = true
	return nil
}

// Start launches all enabled sub-controllers, custom registered Plugins, the coalesced status
// reporter, and the optional cross-cluster pull-sync loop. It blocks until ctx is cancelled
// and gracefully drains all loops before flushing pending status reports.
func (m *Module) Start(ctx context.Context) error {
	if !m.started.CompareAndSwap(false, true) {
		return errors.New("device-plugin manager module already started")
	}
	defer close(m.runDone)

	// Best-effort eager hydration on startup so host-driven ApplyDesiredState calls
	// benefit from restart deduplication even when DesiredSource is nil.
	if err := m.Hydrate(ctx); err != nil {
		m.opts.Logger.Warnf("initial state hydration failed (will retry before applying tasks): %v", err)
	}

	reporterStopCh := make(chan struct{})
	go m.reporter.Run(reporterStopCh)

	if m.switchWorker != nil {
		go m.switchWorker.Run(ctx)
	}
	if m.upgradeCtrl != nil {
		go m.upgradeCtrl.Run(ctx)
	}
	if m.bootstrapRunner != nil {
		go m.bootstrapRunner.Run(ctx)
	}
	if m.deviceStackCtrl != nil {
		go m.deviceStackCtrl.Run(ctx)
	}

	var pluginWG sync.WaitGroup
	for _, p := range m.plugins {
		plugin := p
		pluginWG.Add(1)
		go func() {
			defer pluginWG.Done()
			if err := plugin.Start(ctx); err != nil && !errors.Is(err, context.Canceled) {
				m.opts.Logger.Errorf("plugin %q exited with error: %v", plugin.Name(), err)
			}
		}()
	}

	if m.syncer != nil {
		go m.syncer.Run(ctx)
	}

	<-ctx.Done()

	// Drain pull-sync, built-in reconcilers, and custom plugins before flushing the reporter.
	if m.syncer != nil {
		m.syncer.Wait()
	}
	if m.switchWorker != nil {
		m.switchWorker.Wait()
	}
	if m.upgradeCtrl != nil {
		m.upgradeCtrl.Wait()
	}
	if m.bootstrapRunner != nil {
		m.bootstrapRunner.Wait()
	}
	if m.deviceStackCtrl != nil {
		m.deviceStackCtrl.Wait()
	}
	pluginWG.Wait()

	close(reporterStopCh)
	m.reporter.Wait()
	return nil
}

// Wait blocks until Start has fully drained and shut down.
func (m *Module) Wait() {
	<-m.runDone
}

// Ready reports whether all enabled built-in controllers and registered custom Plugins are ready.
func (m *Module) Ready() bool {
	if !m.started.Load() {
		return false
	}
	if m.deviceStackCtrl != nil && !m.deviceStackCtrl.Ready() {
		return false
	}
	if m.upgradeCtrl != nil && !m.upgradeCtrl.Ready() {
		return false
	}
	for _, p := range m.plugins {
		if !p.Ready() {
			return false
		}
	}
	return true
}

// Health returns a structured health snapshot across built-in features, custom Plugins, and sync/report loops.
func (m *Module) Health() deviceplugin.HealthStatus {
	comps := map[string]deviceplugin.ComponentHealth{
		"deviceStack": {
			Enabled: m.deviceStackCtrl != nil,
			Ready:   m.deviceStackCtrl == nil || m.deviceStackCtrl.Ready(),
			Healthy: true,
		},
		"passthroughBootstrap": {
			Enabled: m.bootstrapRunner != nil,
			Ready:   m.bootstrapRunner == nil || m.started.Load(),
			Healthy: true,
		},
		"gpuModeSwitch": {
			Enabled: m.switchWorker != nil,
			Ready:   m.switchWorker == nil || m.started.Load(),
			Healthy: true,
		},
		"pluginUpgrade": {
			Enabled: m.upgradeCtrl != nil,
			Ready:   m.upgradeCtrl == nil || m.upgradeCtrl.Ready(),
			Healthy: true,
		},
	}

	if m.bootstrapRunner != nil {
		if st, ok := m.bootstrapRunner.GetStatus(); ok {
			c := comps["passthroughBootstrap"]
			c.Phase = string(st.Phase)
			c.Message = st.Message
			c.Healthy = st.Phase != api.PassthroughPhaseFailed
			comps["passthroughBootstrap"] = c
		}
	}
	if m.upgradeCtrl != nil {
		if st, ok := m.upgradeCtrl.GetStatus(); ok {
			c := comps["pluginUpgrade"]
			c.Phase = string(st.Phase)
			c.Message = st.Message
			c.Healthy = st.Phase != api.PluginPhaseFailed
			comps["pluginUpgrade"] = c
		}
	}

	healthy := true
	msg := "ok"
	for _, p := range m.plugins {
		ph := p.Health()
		ph.Enabled = true
		comps[p.Name()] = ph
		if !ph.Healthy {
			healthy = false
			msg = fmt.Sprintf("plugin %q unhealthy: %s", p.Name(), ph.Message)
		}
	}

	if m.syncer != nil {
		rev, _, syncErr := m.syncer.Status()
		comps["pullSync"] = deviceplugin.ComponentHealth{
			Enabled: true,
			Ready:   m.started.Load(),
			Healthy: syncErr == "",
			Phase:   rev,
			Message: syncErr,
		}
		if syncErr != "" {
			healthy = false
			msg = "pull-sync degraded: " + syncErr
		}
	}
	if repErr := m.reporter.LastError(); repErr != "" {
		comps["statusReporter"] = deviceplugin.ComponentHealth{
			Enabled: true,
			Ready:   m.started.Load(),
			Healthy: false,
			Message: repErr,
		}
		healthy = false
		msg = "status reporter degraded: " + repErr
	}

	return deviceplugin.HealthStatus{
		Module:     m.Name(),
		Healthy:    healthy,
		Ready:      m.Ready(),
		Message:    msg,
		Components: comps,
		UpdatedAt:  m.opts.Clock(),
	}
}

// ApplyDesiredState converges all enabled built-in features and registered custom Plugins
// toward a declarative ClusterDesiredState snapshot (called by SyncLoop or directly by a host pull loop).
func (m *Module) ApplyDesiredState(ctx context.Context, desired api.ClusterDesiredState) error {
	if desired.ClusterID == "" {
		desired.ClusterID = m.opts.ClusterID
	}
	if err := desired.Validate(m.opts.PluginNamespace); err != nil {
		return fmt.Errorf("invalid desired state: %w", err)
	}

	// Ensure state hydration completed before applying any NodeGPUModeTasks (covers host-owned pull loops).
	if len(desired.NodeGPUModeTasks) > 0 {
		if err := m.Hydrate(ctx); err != nil {
			return fmt.Errorf("hydrate persisted switch statuses before applying desired tasks: %w", err)
		}
	}

	m.applyMu.Lock()
	defer m.applyMu.Unlock()

	var errs []error

	// 1. Passthrough bootstrap config
	if m.bootstrapRunner != nil && desired.PassthroughBootstrap != nil {
		if m.lastBootstrapSpec == nil || !reflect.DeepEqual(*m.lastBootstrapSpec, *desired.PassthroughBootstrap) {
			if err := m.bootstrapRunner.ApplySpec(*desired.PassthroughBootstrap); err != nil {
				errs = append(errs, fmt.Errorf("apply passthroughBootstrap: %w", err))
			} else {
				cp := *desired.PassthroughBootstrap
				m.lastBootstrapSpec = &cp
			}
		}
	}

	// 2. Multi-architecture DeviceStack profile matrix
	if m.deviceStackCtrl != nil && desired.DeviceStack != nil && m.opts.DeviceStackSyncMode == ConfigSyncModeSyncToConfigMap {
		h := desired.DeviceStack.Hash()
		if h != m.lastDeviceStackHash {
			if err := m.deviceStackCtrl.SyncConfig(ctx, *desired.DeviceStack); err != nil {
				errs = append(errs, fmt.Errorf("sync deviceStack config: %w", err))
			} else {
				m.lastDeviceStackHash = h
			}
		}
	}

	// 3. Volcano vGPU plugin upgrade spec
	if m.upgradeCtrl != nil && desired.PluginUpgrade != nil {
		spec := *desired.PluginUpgrade
		if spec.ClusterID == "" {
			spec.ClusterID = m.opts.ClusterID
		}
		if m.lastUpgradeSpec == nil || !reflect.DeepEqual(*m.lastUpgradeSpec, spec) {
			if err := m.upgradeCtrl.ApplySpec(spec); err != nil {
				errs = append(errs, fmt.Errorf("apply pluginUpgrade: %w", err))
			} else {
				cp := spec
				m.lastUpgradeSpec = &cp
			}
		}
	}

	// 4. Node GPU mode switch tasks (level-triggered, idempotent per TaskID)
	if m.switchWorker != nil {
		for _, task := range desired.NodeGPUModeTasks {
			if task.ClusterID == "" {
				task.ClusterID = m.opts.ClusterID
			}
			accepted, st, err := m.switchWorker.ApplyDesired(task)
			if err != nil {
				if errors.Is(err, reconciler.ErrSwitchInProgress) {
					m.opts.Logger.Infof("node %q already has switch in progress (task=%s, phase=%s); deferring task=%s",
						task.NodeName, st.TaskID, st.Phase, task.TaskID)
					continue
				}
				errs = append(errs, fmt.Errorf("apply switch task for node %q: %w", task.NodeName, err))
				continue
			}
			if accepted {
				m.opts.Logger.Infof("queued GPU mode switch for node=%q task=%q targetMode=%s",
					task.NodeName, task.TaskID, task.TargetMode)
			}
		}
	}

	// 5. Route ClusterDesiredState.Extensions[pluginName] to registered custom Plugins (deduplicated by hash).
	for _, p := range m.plugins {
		name := p.Name()
		raw, ok := desired.Extensions[name]
		if !ok {
			continue
		}
		sum := sha256.Sum256(raw)
		h := hex.EncodeToString(sum[:8])
		if m.lastPluginCfgHashes[name] == h {
			continue
		}
		if err := p.ApplyConfig(ctx, raw); err != nil {
			errs = append(errs, fmt.Errorf("apply config for plugin %q: %w", name, err))
			continue
		}
		m.lastPluginCfgHashes[name] = h
	}

	return errors.Join(errs...)
}

// IngestHardwareReport feeds a NodeHardwareReport directly in-process from a host maas-manager's
// existing agent heartbeat/reporting handler to DeviceStack and any registered HardwareAwarePlugin.
func (m *Module) IngestHardwareReport(ctx context.Context, report api.NodeHardwareReport) error {
	if report.ClusterID == "" {
		report.ClusterID = m.opts.ClusterID
	}
	if err := report.Validate(); err != nil {
		return err
	}

	handled := false
	var errs []error
	if m.deviceStackCtrl != nil {
		handled = true
		if err := m.deviceStackCtrl.RecordHardwareReport(report); err != nil {
			errs = append(errs, err)
		}
	}
	for _, p := range m.plugins {
		if hwp, ok := p.(HardwareAwarePlugin); ok {
			handled = true
			if err := hwp.OnHardwareReport(ctx, report); err != nil {
				errs = append(errs, fmt.Errorf("plugin %q hardware report: %w", p.Name(), err))
			}
		}
	}
	if !handled {
		return fmt.Errorf("%w: deviceStack", ErrFeatureDisabled)
	}
	return errors.Join(errs...)
}

// SubmitNodeSwitch imperatively enqueues a single node GPU mode switch (used by HTTP bridge or direct host calls).
func (m *Module) SubmitNodeSwitch(req api.SwitchRequest) (api.SwitchStatus, error) {
	if m.switchWorker == nil {
		return api.SwitchStatus{}, fmt.Errorf("%w: gpuModeSwitch", ErrFeatureDisabled)
	}
	if req.ClusterID == "" {
		req.ClusterID = m.opts.ClusterID
	}
	if err := req.Validate(); err != nil {
		return api.SwitchStatus{}, err
	}
	return m.switchWorker.Enqueue(req)
}

// GetNodeSwitchStatus returns the latest recorded GPU mode switch status for nodeName.
func (m *Module) GetNodeSwitchStatus(nodeName string) (api.SwitchStatus, bool) {
	if m.switchWorker == nil {
		return api.SwitchStatus{}, false
	}
	return m.switchWorker.GetStatus(nodeName)
}

// ListNodeSwitchStatuses returns all recorded node GPU mode switch statuses.
func (m *Module) ListNodeSwitchStatuses() []api.SwitchStatus {
	if m.switchWorker == nil {
		return nil
	}
	return m.switchWorker.ListStatuses()
}

// ApplyPluginUpgrade imperatively updates the desired Volcano plugin upgrade spec.
func (m *Module) ApplyPluginUpgrade(spec api.PluginUpgradeSpec) error {
	if m.upgradeCtrl == nil {
		return fmt.Errorf("%w: pluginUpgrade", ErrFeatureDisabled)
	}
	if spec.ClusterID == "" {
		spec.ClusterID = m.opts.ClusterID
	}
	return m.upgradeCtrl.ApplySpec(spec)
}

// GetPluginUpgradeStatus returns the latest Volcano plugin upgrade status.
func (m *Module) GetPluginUpgradeStatus() (api.PluginUpgradeStatus, bool) {
	if m.upgradeCtrl == nil {
		return api.PluginUpgradeStatus{}, false
	}
	return m.upgradeCtrl.GetStatus()
}

// GetPassthroughBootstrapStatus returns the latest default passthrough plugin bootstrap status.
func (m *Module) GetPassthroughBootstrapStatus() (api.PassthroughBootstrapStatus, bool) {
	if m.bootstrapRunner == nil {
		return api.PassthroughBootstrapStatus{}, false
	}
	return m.bootstrapRunner.GetStatus()
}

// GetDeviceStackState returns the authoritative DeviceStackState for nodeName.
func (m *Module) GetDeviceStackState(ctx context.Context, nodeName string) (*v1alpha1.DeviceStackState, error) {
	if m.deviceStackCtrl == nil {
		return nil, fmt.Errorf("%w: deviceStack", ErrFeatureDisabled)
	}
	return m.deviceStackCtrl.GetState(ctx, nodeName)
}

// ListDeviceStackStates returns all recorded DeviceStackState objects in the cluster.
func (m *Module) ListDeviceStackStates(ctx context.Context) ([]v1alpha1.DeviceStackState, error) {
	if m.deviceStackCtrl == nil {
		return nil, fmt.Errorf("%w: deviceStack", ErrFeatureDisabled)
	}
	return m.deviceStackCtrl.ListStates(ctx)
}

// SyncOnce triggers a single pull-sync pass immediately (useful in deterministic tests or manual refresh triggers).
func (m *Module) SyncOnce(ctx context.Context) error {
	if m.syncer == nil {
		return errors.New("DesiredSource is not configured")
	}
	return m.syncer.syncOnce(ctx)
}
