package manager_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/apis/maas/v1alpha1"
	"github.com/sangfor/maas/pkg/deviceplugin"
	"github.com/sangfor/maas/pkg/deviceplugin/adapter/memstore"
	dpcontroller "github.com/sangfor/maas/pkg/deviceplugin/controller"
	dpmanager "github.com/sangfor/maas/pkg/deviceplugin/manager"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

type flakySink struct {
	inner     dpmanager.ObservedStateSink
	failTimes atomic.Int32
	attempts  atomic.Int32
}

func (f *flakySink) ReportPassthroughBootstrap(ctx context.Context, st api.PassthroughBootstrapStatus) error {
	return f.inner.ReportPassthroughBootstrap(ctx, st)
}

func (f *flakySink) ReportPluginUpgrade(ctx context.Context, st api.PluginUpgradeStatus) error {
	return f.inner.ReportPluginUpgrade(ctx, st)
}

func (f *flakySink) ReportNodeSwitchStatus(ctx context.Context, st api.SwitchStatus) error {
	f.attempts.Add(1)
	if f.failTimes.Add(-1) >= 0 {
		return errors.New("simulated PG write failure")
	}
	return f.inner.ReportNodeSwitchStatus(ctx, st)
}

func (f *flakySink) ReportNodeDeviceStack(ctx context.Context, st api.NodeDeviceStackStatus) error {
	return f.inner.ReportNodeDeviceStack(ctx, st)
}

type staticHydrator struct {
	mu       sync.Mutex
	statuses []api.SwitchStatus
}

func (h *staticHydrator) LoadNodeSwitchStatuses(_ context.Context, _ string) ([]api.SwitchStatus, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]api.SwitchStatus(nil), h.statuses...), nil
}

func TestManagerResumesInterruptedHydratedTaskAndRetriesReporter(t *testing.T) {
	const clusterID = "resume-cluster"

	store := memstore.New()
	_, err := store.UpsertNodeSwitchTask(context.Background(), clusterID, api.SwitchRequest{
		TaskID:     "task-interrupted-1",
		ClusterID:  clusterID,
		NodeName:   "cpu-node",
		TargetMode: api.GPUModeVGPU,
	})
	if err != nil {
		t.Fatalf("UpsertNodeSwitchTask: %v", err)
	}

	// Simulate an interrupted non-terminal task from a crashed prior manager instance.
	hydrator := &staticHydrator{
		statuses: []api.SwitchStatus{
			{
				TaskID:     "task-interrupted-1",
				ClusterID:  clusterID,
				NodeName:   "cpu-node",
				TargetMode: api.GPUModeVGPU,
				Phase:      api.PhaseChecking,
				UpdatedAt:  time.Now().UTC().Add(-time.Minute),
			},
		},
	}

	sink := &flakySink{inner: store}
	sink.failTimes.Store(2) // fail first 2 PG writes to verify coalescingReporter retry

	kubeClient := fake.NewSimpleClientset(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-node"},
	})

	mod, err := dpmanager.NewModule(dpmanager.Options{
		ClusterID:       clusterID,
		KubeClient:      kubeClient,
		DesiredSource:   store,
		ObservedSink:    sink,
		StateHydrator:   hydrator,
		SyncInterval:    25 * time.Millisecond,
		ReportRetryBase: 15 * time.Millisecond,
		ReportRetryMax:  50 * time.Millisecond,
		Features:        dpmanager.FeatureToggles{GPUModeSwitch: true},
		Logger:          deviceplugin.NopLogger{},
	})
	if err != nil {
		t.Fatalf("NewModule: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = mod.Start(ctx) }()

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		st, _ := store.GetNodeSwitchStatus(ctx, clusterID, "cpu-node")
		if st != nil && st.TaskID == "task-interrupted-1" && st.Phase == api.PhaseTerminated && st.Reason == api.ReasonNonNvidiaGPU {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	mod.Wait()

	st, _ := store.GetNodeSwitchStatus(context.Background(), clusterID, "cpu-node")
	if st == nil || st.Phase != api.PhaseTerminated || st.Reason != api.ReasonNonNvidiaGPU {
		t.Fatalf("expected interrupted hydrated task to resume and report Terminated(NonNvidiaGPU) after reporter retries, got %+v (attempts=%d)", st, sink.attempts.Load())
	}
	if sink.attempts.Load() < 3 {
		t.Fatalf("expected at least 3 sink delivery attempts (2 failures + 1 success), got %d", sink.attempts.Load())
	}
}

type sampleVNPUPlugin struct {
	rt         dpmanager.PluginRuntime
	ready      atomic.Bool
	applyCount atomic.Int32
	hwCount    atomic.Int32
	mu         sync.Mutex
	lastMode   string
}

func (p *sampleVNPUPlugin) Name() string { return "ascend-vnpu" }

func (p *sampleVNPUPlugin) Init(rt dpmanager.PluginRuntime) error {
	p.rt = rt
	return nil
}

func (p *sampleVNPUPlugin) Start(ctx context.Context) error {
	p.ready.Store(true)
	<-ctx.Done()
	return nil
}

func (p *sampleVNPUPlugin) ApplyConfig(_ context.Context, rawSpec json.RawMessage) error {
	var spec struct {
		Template string `json:"template"`
	}
	if err := json.Unmarshal(rawSpec, &spec); err != nil {
		return err
	}
	p.applyCount.Add(1)
	p.mu.Lock()
	p.lastMode = spec.Template
	p.mu.Unlock()
	return p.rt.StatusEmitter.Emit(p.Name(), "npu-node-1", map[string]string{
		"phase":    "Ready",
		"template": spec.Template,
	})
}

func (p *sampleVNPUPlugin) OnHardwareReport(_ context.Context, report api.NodeHardwareReport) error {
	p.hwCount.Add(1)
	return p.rt.StatusEmitter.Emit(p.Name(), report.NodeName, map[string]any{
		"arch":    report.Arch,
		"vendors": report.Vendors(),
	})
}

func (p *sampleVNPUPlugin) Ready() bool { return p.ready.Load() }
func (p *sampleVNPUPlugin) Health() deviceplugin.ComponentHealth {
	return deviceplugin.ComponentHealth{Enabled: true, Ready: p.Ready(), Healthy: true, Phase: "Ready"}
}

func TestManagerCustomPluginRegistryExtensionsAndHardwareFanOut(t *testing.T) {
	const clusterID = "ext-cluster-1"
	ctx, cancel := context.WithCancel(context.Background())
	store := memstore.New()

	ctrl, err := dpcontroller.NewModule(dpcontroller.Options{
		DesiredStore:  store,
		ObservedStore: store,
		Logger:        deviceplugin.NopLogger{},
	})
	if err != nil {
		t.Fatalf("dpcontroller.NewModule: %v", err)
	}
	ctrl.RegisterPluginValidator("ascend-vnpu", func(raw json.RawMessage) error {
		var s struct {
			Template string `json:"template"`
		}
		if err := json.Unmarshal(raw, &s); err != nil || s.Template == "" {
			return errors.New("template is required")
		}
		return nil
	})
	if _, err := ctrl.SetPluginConfig(ctx, clusterID, "ascend-vnpu", map[string]string{}); err == nil {
		t.Fatal("expected invalid plugin config to be rejected by validator")
	}
	if _, err := ctrl.SetPluginConfig(ctx, clusterID, "ascend-vnpu", map[string]string{"template": "vir04"}); err != nil {
		t.Fatalf("SetPluginConfig: %v", err)
	}

	plugin := &sampleVNPUPlugin{}
	mgr, err := dpmanager.NewModule(dpmanager.Options{
		ClusterID:       clusterID,
		KubeClient:      fake.NewSimpleClientset(),
		DesiredSource:   store,
		ObservedSink:    store,
		SyncInterval:    20 * time.Millisecond,
		ReportRetryBase: 10 * time.Millisecond,
		Features:        dpmanager.FeatureToggles{}, // zero built-in features enabled; custom plugin runs standalone!
		Plugins:         []dpmanager.Plugin{plugin},
		Logger:          deviceplugin.NopLogger{},
	})
	if err != nil {
		t.Fatalf("dpmanager.NewModule: %v", err)
	}
	go func() { _ = mgr.Start(ctx) }()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		raw, _ := ctrl.GetPluginStatus(ctx, clusterID, "ascend-vnpu", "npu-node-1")
		if len(raw) > 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	raw, err := ctrl.GetPluginStatus(ctx, clusterID, "ascend-vnpu", "npu-node-1")
	if err != nil || len(raw) == 0 {
		t.Fatalf("expected custom plugin status reported back to controller, got %q err=%v", string(raw), err)
	}
	// Hash dedup: unchanged pulls must not re-invoke ApplyConfig.
	time.Sleep(80 * time.Millisecond)
	if got := plugin.applyCount.Load(); got != 1 {
		t.Fatalf("expected ApplyConfig called exactly once for unchanged spec, got %d", got)
	}

	// Verify HardwareAwarePlugin receives IngestHardwareReport even when built-in DeviceStack is disabled.
	if err := mgr.IngestHardwareReport(ctx, api.NodeHardwareReport{
		NodeName: "npu-node-2",
		Arch:     api.CPUArchARM,
		Devices:  []api.AcceleratorDevice{{Vendor: api.VendorAscend, Count: 8}},
	}); err != nil {
		t.Fatalf("IngestHardwareReport: %v", err)
	}
	if plugin.hwCount.Load() != 1 {
		t.Fatalf("expected HardwareAwarePlugin OnHardwareReport called once, got %d", plugin.hwCount.Load())
	}
	if h := mgr.Health(); !h.Healthy || !h.Ready || !h.Components["ascend-vnpu"].Enabled {
		t.Fatalf("unexpected health with custom plugin: %+v", h)
	}

	cancel()
	mgr.Wait()
}

type fakeCustomInstaller struct {
	called atomic.Int32
}

func (f *fakeCustomInstaller) Reconcile(
	_ context.Context,
	node *corev1.Node,
	profileName string,
	comp api.ComponentSpec,
	now metav1.Time,
) (v1alpha1.ComponentState, bool, error) {
	f.called.Add(1)
	return v1alpha1.ComponentState{
		Name:               comp.Name,
		Profile:            profileName,
		Kind:               comp.EffectiveKind(),
		Namespace:          comp.EffectiveNamespace("kube-system"),
		ResourceName:       comp.EffectiveResourceName(),
		Phase:              v1alpha1.ComponentPhaseReady,
		ManagedByMaas:      true,
		ReadyOnNode:        true,
		Reason:             "CustomInstallerReady",
		Message:            "installed by custom template installer on " + node.Name,
		LastTransitionTime: &now,
	}, false, nil
}

func TestManagerCustomComponentInstallerAndHostOwnedPullHydration(t *testing.T) {
	const clusterID = "host-loop-cluster"
	ctx, cancel := context.WithCancel(context.Background())

	store := memstore.New()
	// Pre-populate a terminal switch status in PG to prove Hydration runs even when DesiredSource == nil!
	_ = store.SaveNodeSwitchStatus(ctx, api.SwitchStatus{
		TaskID:     "hist-task-1",
		ClusterID:  clusterID,
		NodeName:   "n1",
		TargetMode: api.GPUModeVGPU,
		Phase:      api.PhaseTerminated,
		Reason:     api.ReasonNonNvidiaGPU,
		UpdatedAt:  time.Now().UTC(),
	})

	installer := &fakeCustomInstaller{}
	kubeClient := fake.NewSimpleClientset(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "n1"},
	})

	mgr, err := dpmanager.NewModule(dpmanager.Options{
		ClusterID:     clusterID,
		KubeClient:    kubeClient,
		DesiredSource: nil, // host framework owns the PG pull loop and calls ApplyDesiredState directly!
		ObservedSink:  store,
		StateHydrator: store,
		Features: dpmanager.FeatureToggles{
			DeviceStack:   true,
			GPUModeSwitch: true,
		},
		ComponentInstallers: map[string]dpmanager.ComponentInstaller{
			"custom-ascend-helm": installer,
		},
		Logger: deviceplugin.NopLogger{},
	})
	if err != nil {
		t.Fatalf("NewModule: %v", err)
	}
	go func() { _ = mgr.Start(ctx) }()

	// Host pull loop directly feeds desired state containing historical terminal task + custom installer profile.
	if err := mgr.ApplyDesiredState(ctx, api.ClusterDesiredState{
		ClusterID: clusterID,
		DeviceStack: &api.DeviceStackConfig{
			Version: "v1",
			Profiles: []api.DeviceProfileSpec{
				{
					Name:  "arm-ascend",
					Match: api.ProfileMatch{Arch: api.CPUArchARM, Vendor: api.VendorAscend},
					Components: []api.ComponentSpec{
						{
							Name:     "ascend-custom",
							Template: "custom-ascend-helm",
						},
					},
				},
			},
		},
		NodeGPUModeTasks: []api.SwitchRequest{
			{TaskID: "hist-task-1", NodeName: "n1", TargetMode: api.GPUModeVGPU},
		},
	}); err != nil {
		t.Fatalf("ApplyDesiredState: %v", err)
	}

	// Historical terminal task must remain untouched (hydrated) and never regress to Pending.
	st, ok := mgr.GetNodeSwitchStatus("n1")
	if !ok || st.TaskID != "hist-task-1" || st.Phase != api.PhaseTerminated {
		t.Fatalf("expected hydrated terminal status preserved under host-owned pull loop, got ok=%v st=%+v", ok, st)
	}

	// Trigger device stack reconciliation on n1 and verify custom installer executed.
	if err := mgr.IngestHardwareReport(ctx, api.NodeHardwareReport{
		NodeName: "n1",
		Arch:     api.CPUArchARM,
		Devices:  []api.AcceleratorDevice{{Vendor: api.VendorAscend, Count: 4}},
	}); err != nil {
		t.Fatalf("IngestHardwareReport: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && installer.called.Load() == 0 {
		time.Sleep(15 * time.Millisecond)
	}
	if installer.called.Load() == 0 {
		t.Fatal("expected custom ComponentInstaller to be invoked for template custom-ascend-helm")
	}

	cancel()
	mgr.Wait()
}
