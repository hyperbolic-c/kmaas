package integration

import (
	"context"
	"errors"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/deviceplugin"
	"github.com/sangfor/maas/pkg/deviceplugin/adapter/httpbridge"
	"github.com/sangfor/maas/pkg/deviceplugin/adapter/memstore"
	dpagent "github.com/sangfor/maas/pkg/deviceplugin/agent"
	dpcontroller "github.com/sangfor/maas/pkg/deviceplugin/controller"
	dpmanager "github.com/sangfor/maas/pkg/deviceplugin/manager"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

type countingOccupancy struct {
	mu       sync.Mutex
	delegate checker.OccupancyChecker
	calls    map[string]int
}

func (c *countingOccupancy) FindOccupyingPods(ctx context.Context, nodeName string) ([]string, error) {
	c.mu.Lock()
	if c.calls == nil {
		c.calls = map[string]int{}
	}
	c.calls[nodeName]++
	c.mu.Unlock()
	return c.delegate.FindOccupyingPods(ctx, nodeName)
}

func (c *countingOccupancy) count(nodeName string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[nodeName]
}

type flakyDesiredSource struct {
	inner     dpmanager.DesiredStateSource
	failCount atomic.Int32
}

func (f *flakyDesiredSource) PullDesiredState(ctx context.Context, clusterID, lastRev string) (*api.ClusterDesiredState, bool, error) {
	if f.failCount.Add(-1) >= 0 {
		return nil, false, errors.New("simulated cross-cluster PG timeout")
	}
	return f.inner.PullDesiredState(ctx, clusterID, lastRev)
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestPullSyncEndToEndLifecycleIdempotencyAndRestartHydration(t *testing.T) {
	const clusterID = "pg-pull-cluster-1"

	// Shared in-memory store simulating management-cluster PostgreSQL.
	pgStore := memstore.New()

	ctrlMod, err := dpcontroller.NewModule(dpcontroller.Options{
		DesiredStore:  pgStore,
		ObservedStore: pgStore,
		Logger:        deviceplugin.NopLogger{},
	})
	if err != nil {
		t.Fatalf("dpcontroller.NewModule: %v", err)
	}

	// Seed compute-cluster K8s objects:
	// - gpu-idle: NVIDIA passthrough node ready to switch to vGPU
	// - gpu-busy: NVIDIA passthrough node occupied by a running vLLM pod
	// - c86-hygon-1: Hygon DCU node for heterogeneous device-stack test
	gpuIdle := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "gpu-idle",
			UID:    types.UID("uid-gpu-idle"),
			Labels: map[string]string{checker.LabelNvidiaGPUPresent: "true"},
		},
		Status: corev1.NodeStatus{
			Capacity:    corev1.ResourceList{checker.ResourceNvidiaGPU: resource.MustParse("2")},
			Allocatable: corev1.ResourceList{checker.ResourceNvidiaGPU: resource.MustParse("2")},
		},
	}
	gpuBusy := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "gpu-busy",
			UID:    types.UID("uid-gpu-busy"),
			Labels: map[string]string{checker.LabelNvidiaGPUPresent: "true"},
		},
		Status: corev1.NodeStatus{
			Capacity:    corev1.ResourceList{checker.ResourceNvidiaGPU: resource.MustParse("2")},
			Allocatable: corev1.ResourceList{checker.ResourceNvidiaGPU: resource.MustParse("2")},
		},
	}
	c86Node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "c86-hygon-1",
			UID:  types.UID("uid-c86-hygon-1"),
		},
	}
	busyPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "vllm-serve-0", Namespace: "inference"},
		Spec: corev1.PodSpec{
			NodeName: "gpu-busy",
			Containers: []corev1.Container{
				{
					Name: "vllm",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{checker.ResourceNvidiaGPU: resource.MustParse("1")},
					},
				},
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	kubeClient := fake.NewSimpleClientset(gpuIdle, gpuBusy, c86Node, busyPod)
	occ := &countingOccupancy{delegate: checker.NewKubeOccupancyChecker(kubeClient, manifests.DefaultPluginNamespace)}

	// Wrap pgStore in flakyDesiredSource to also verify transient cross-cluster pull failures degrade gracefully.
	flakySource := &flakyDesiredSource{inner: pgStore}
	flakySource.failCount.Store(2)

	// Start compute-cluster ManagerModule (DynamicClient == nil tests CRD-free degradation to PG-only reporting!).
	mgrMod, err := dpmanager.NewModule(dpmanager.Options{
		ClusterID:        clusterID,
		KubeClient:       kubeClient,
		DynamicClient:    nil, // verify graceful degradation when CRD is not installed
		DesiredSource:    flakySource,
		ObservedSink:     pgStore,
		StateHydrator:    pgStore,
		SyncInterval:     30 * time.Millisecond,
		SyncMaxBackoff:   50 * time.Millisecond,
		ReportRetryBase:  10 * time.Millisecond,
		ReportRetryMax:   50 * time.Millisecond,
		Features:         dpmanager.AllFeatures(),
		OccupancyChecker: occ,
		Logger:           deviceplugin.NopLogger{},
		Defaults: dpmanager.LocalDefaults{
			InstallDefaultPassthrough: false, // initially disabled locally; will be enabled via PG pull!
			RequeueInterval:           25 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("dpmanager.NewModule: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = mgrMod.Start(ctx) }()

	// Controller writes desired PassthroughBootstrap + custom DeviceStackConfig + Node switches into PG.
	if _, err := ctrlMod.SetPassthroughBootstrap(ctx, clusterID, api.PassthroughBootstrapSpec{
		Enabled: true,
		Image:   "nvcr.io/nvidia/k8s-device-plugin:v0.17.2",
	}); err != nil {
		t.Fatalf("SetPassthroughBootstrap: %v", err)
	}

	customStack := api.DeviceStackConfig{
		Version: "v1",
		Profiles: []api.DeviceProfileSpec{
			{
				Name:  "c86-hygon",
				Match: api.ProfileMatch{Arch: api.CPUArchC86, Vendor: api.VendorHygon},
				Components: []api.ComponentSpec{
					{
						Name:         "hygon-dcu-device-plugin",
						ResourceName: "hygon-dcu-device-plugin",
						Image:        "registry.hygon.cn/dcu/k8s-dcu-device-plugin:v2.0.0-pg",
					},
				},
			},
		},
	}
	if _, err := ctrlMod.SetDeviceStackConfig(ctx, clusterID, customStack); err != nil {
		t.Fatalf("SetDeviceStackConfig: %v", err)
	}

	// Simulate K8s DaemonSet controller marking created DaemonSets ready and registering vGPU resources.
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				// Mark passthrough DS ready once created.
				if ds, err := kubeClient.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.PassthroughDaemonSetName, metav1.GetOptions{}); err == nil {
					if ds.Status.NumberReady < 2 {
						upd := ds.DeepCopy()
						upd.Status.ObservedGeneration = upd.Generation
						upd.Status.DesiredNumberScheduled = 2
						upd.Status.UpdatedNumberScheduled = 2
						upd.Status.NumberReady = 2
						upd.Status.NumberAvailable = 2
						_, _ = kubeClient.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).UpdateStatus(ctx, upd, metav1.UpdateOptions{})
					}
				}
				// Mark hygon DS pod Ready once created.
				if ds, err := kubeClient.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, "hygon-dcu-device-plugin", metav1.GetOptions{}); err == nil {
					if _, pErr := kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Get(ctx, "hygon-pod-1", metav1.GetOptions{}); pErr != nil {
						_, _ = kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, &corev1.Pod{
							ObjectMeta: metav1.ObjectMeta{
								Name:        "hygon-pod-1",
								Namespace:   manifests.DefaultPluginNamespace,
								Labels:      ds.Spec.Template.Labels,
								Annotations: ds.Spec.Template.Annotations,
							},
							Spec: corev1.PodSpec{
								NodeName:   "c86-hygon-1",
								Containers: ds.Spec.Template.Spec.Containers,
							},
							Status: corev1.PodStatus{
								Phase: corev1.PodRunning,
								Conditions: []corev1.PodCondition{
									{Type: corev1.PodReady, Status: corev1.ConditionTrue},
								},
							},
						}, metav1.CreateOptions{})
					}
				}
				// Mark volcano plugin pod Ready and advertise vGPU resources on any node labeled gpu-mode=vgpu.
				if _, err := kubeClient.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{}); err == nil {
					nodes, _ := kubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
					for i := range nodes.Items {
						n := &nodes.Items[i]
						if n.Labels[api.NodeGPUModeLabel] != string(api.GPUModeVGPU) {
							continue
						}
						podName := "volcano-" + n.Name
						if _, pErr := kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Get(ctx, podName, metav1.GetOptions{}); pErr != nil {
							_, _ = kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, &corev1.Pod{
								ObjectMeta: metav1.ObjectMeta{
									Name:      podName,
									Namespace: manifests.DefaultPluginNamespace,
									Labels:    map[string]string{manifests.VolcanoPodLabelKey: manifests.VolcanoPodLabelValue},
								},
								Spec: corev1.PodSpec{NodeName: n.Name},
								Status: corev1.PodStatus{
									Phase: corev1.PodRunning,
									Conditions: []corev1.PodCondition{
										{Type: corev1.PodReady, Status: corev1.ConditionTrue},
									},
								},
							}, metav1.CreateOptions{})
						}
						if _, ok := n.Status.Allocatable[checker.ResourceVolcanoVGPUNum]; !ok {
							upd := n.DeepCopy()
							if upd.Status.Allocatable == nil {
								upd.Status.Allocatable = corev1.ResourceList{}
							}
							upd.Status.Allocatable[checker.ResourceVolcanoVGPUNum] = resource.MustParse("20")
							_, _ = kubeClient.CoreV1().Nodes().Update(ctx, upd, metav1.UpdateOptions{})
						}
					}
				}
			}
		}
	}()

	// 1. Wait for passthrough bootstrap enabled via PG pull to reach Ready in PG observed store.
	waitUntil(t, 5*time.Second, "passthrough bootstrap Ready reported to PG", func() bool {
		st, _ := ctrlMod.GetPassthroughBootstrapStatus(ctx, clusterID)
		return st != nil && st.Phase == api.PassthroughPhaseReady && st.Image == "nvcr.io/nvidia/k8s-device-plugin:v0.17.2"
	})

	// 2. Collect synthetic C86-Hygon hardware using pluggable AgentModule and inject in-process into ManagerModule!
	procRoot, sysfsRoot, devRoot := seedSyntheticHost(t, "vendor_id\t: HygonGenuine\n", "0x1d94", "0x53b7", "0x038000")
	agentMod, err := dpagent.NewModule(dpagent.Options{
		ClusterID: clusterID,
		NodeName:  "c86-hygon-1",
		ProcRoot:  procRoot,
		SysfsRoot: sysfsRoot,
		DevRoot:   devRoot,
		RawArch:   "amd64",
		Logger:    deviceplugin.NopLogger{},
	})
	if err != nil {
		t.Fatalf("dpagent.NewModule: %v", err)
	}
	hwReport, err := agentMod.Collect(ctx)
	if err != nil {
		t.Fatalf("agentMod.Collect: %v", err)
	}
	if err := mgrMod.IngestHardwareReport(ctx, hwReport); err != nil {
		t.Fatalf("mgrMod.IngestHardwareReport: %v", err)
	}

	// Verify PG-synced custom Hygon image was reconciled and NodeDeviceStackStatus was reported back to PG (without CRD!).
	waitUntil(t, 5*time.Second, "c86-hygon-1 device stack Ready reported to PG", func() bool {
		st, _ := ctrlMod.GetNodeDeviceStack(ctx, clusterID, "c86-hygon-1")
		return st != nil && st.Phase == "Ready" && st.ProfilesSummary == "c86-hygon" &&
			len(st.Components) == 1 && st.Components[0].Image == "registry.hygon.cn/dcu/k8s-dcu-device-plugin:v2.0.0-pg"
	})

	// 3. Submit two node GPU mode switches into PG: gpu-idle (should Succeed) and gpu-busy (should Terminate with GPUInUse).
	swIdle, err := ctrlMod.SubmitNodeGPUModeSwitch(ctx, clusterID, api.SwitchRequest{
		TaskID:     "task-idle-1",
		NodeName:   "gpu-idle",
		TargetMode: api.GPUModeVGPU,
	})
	if err != nil || swIdle.TaskID != "task-idle-1" {
		t.Fatalf("SubmitNodeGPUModeSwitch idle: %+v err=%v", swIdle, err)
	}
	swBusy, err := ctrlMod.SubmitNodeGPUModeSwitch(ctx, clusterID, api.SwitchRequest{
		TaskID:     "task-busy-1",
		NodeName:   "gpu-busy",
		TargetMode: api.GPUModeVGPU,
	})
	if err != nil || swBusy.TaskID != "task-busy-1" {
		t.Fatalf("SubmitNodeGPUModeSwitch busy: %+v err=%v", swBusy, err)
	}

	waitUntil(t, 5*time.Second, "gpu-idle Succeeded in PG", func() bool {
		st, _ := ctrlMod.GetNodeSwitchStatus(ctx, clusterID, "gpu-idle")
		return st != nil && st.TaskID == "task-idle-1" && st.Phase == api.PhaseSucceeded
	})
	waitUntil(t, 5*time.Second, "gpu-busy Terminated (GPUInUse) in PG", func() bool {
		st, _ := ctrlMod.GetNodeSwitchStatus(ctx, clusterID, "gpu-busy")
		return st != nil && st.TaskID == "task-busy-1" && st.Phase == api.PhaseTerminated && st.Reason == api.ReasonGPUInUse
	})

	// 4. Verify level-triggered pull idempotency: repeated pulls with the same terminal TaskID MUST NOT re-trigger occupancy checks!
	callsAfterTerminal := occ.count("gpu-busy")
	time.Sleep(150 * time.Millisecond) // multiple 30ms pull ticks elapse
	if got := occ.count("gpu-busy"); got != callsAfterTerminal {
		t.Fatalf("expected terminal task-busy-1 not to re-run across pull ticks: calls went from %d to %d", callsAfterTerminal, got)
	}

	// 5. Clear workload on gpu-busy and submit a NEW TaskID: next pull tick must execute and succeed!
	if err := kubeClient.CoreV1().Pods("inference").Delete(ctx, "vllm-serve-0", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete busy pod: %v", err)
	}
	if _, err := ctrlMod.SubmitNodeGPUModeSwitch(ctx, clusterID, api.SwitchRequest{
		TaskID:     "task-busy-2",
		NodeName:   "gpu-busy",
		TargetMode: api.GPUModeVGPU,
	}); err != nil {
		t.Fatalf("SubmitNodeGPUModeSwitch retry: %v", err)
	}
	waitUntil(t, 5*time.Second, "gpu-busy Succeeded with task-busy-2 in PG", func() bool {
		st, _ := ctrlMod.GetNodeSwitchStatus(ctx, clusterID, "gpu-busy")
		return st != nil && st.TaskID == "task-busy-2" && st.Phase == api.PhaseSucceeded
	})

	// 6. Stop ManagerModule #1 and simulate a full manager restart with ONLY GPUModeSwitch enabled!
	// Verify StateHydrator loads terminal statuses so neither task-idle-1 nor task-busy-2 is re-executed.
	cancel()
	mgrMod.Wait()

	occAfterRestart := &countingOccupancy{delegate: checker.NewKubeOccupancyChecker(kubeClient, manifests.DefaultPluginNamespace)}
	mgrRestarted, err := dpmanager.NewModule(dpmanager.Options{
		ClusterID:        clusterID,
		KubeClient:       kubeClient,
		DesiredSource:    pgStore,
		ObservedSink:     pgStore,
		SyncInterval:     25 * time.Millisecond,
		Features:         dpmanager.FeatureToggles{GPUModeSwitch: true},
		OccupancyChecker: occAfterRestart,
		Logger:           deviceplugin.NopLogger{},
	})
	if err != nil {
		t.Fatalf("dpmanager.NewModule restarted: %v", err)
	}

	// Verify disabled features return ErrFeatureDisabled cleanly.
	if err := mgrRestarted.IngestHardwareReport(context.Background(), hwReport); !errors.Is(err, dpmanager.ErrFeatureDisabled) {
		t.Fatalf("expected ErrFeatureDisabled for disabled deviceStack, got %v", err)
	}

	ctx2, cancel2 := context.WithCancel(context.Background())
	go func() { _ = mgrRestarted.Start(ctx2) }()
	time.Sleep(150 * time.Millisecond)
	cancel2()
	mgrRestarted.Wait()

	if occAfterRestart.count("gpu-idle") != 0 || occAfterRestart.count("gpu-busy") != 0 {
		t.Fatalf("expected hydrated terminal tasks not to re-run after manager restart, got idle=%d busy=%d",
			occAfterRestart.count("gpu-idle"), occAfterRestart.count("gpu-busy"))
	}
	if h := mgrRestarted.Health(); h.Components["deviceStack"].Enabled || !h.Components["gpuModeSwitch"].Enabled {
		t.Fatalf("unexpected feature health map: %+v", h.Components)
	}
}

func TestHTTPPullBridgeEndToEnd(t *testing.T) {
	const (
		clusterID = "https-pull-cluster"
		authToken = "bridge-secret-token"
	)

	store := memstore.New()
	ctrlMod, err := dpcontroller.NewModule(dpcontroller.Options{
		DesiredStore:  store,
		ObservedStore: store,
		Logger:        deviceplugin.NopLogger{},
	})
	if err != nil {
		t.Fatalf("dpcontroller.NewModule: %v", err)
	}

	ctrlServer := httptest.NewServer(httpbridge.NewControllerHandler(ctrlMod, httpbridge.ControllerHandlerConfig{
		AuthToken: authToken,
	}).Handler())
	defer ctrlServer.Close()

	// Seed a non-NVIDIA node so switch terminates deterministically with NonNvidiaGPU.
	kubeClient := fake.NewSimpleClientset(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-only-node"},
	})
	pullClient := httpbridge.NewHTTPPullClient(ctrlServer.URL, authToken, ctrlServer.Client())

	mgrMod, err := dpmanager.NewModule(dpmanager.Options{
		ClusterID:       clusterID,
		KubeClient:      kubeClient,
		DesiredSource:   pullClient,
		ObservedSink:    pullClient,
		StateHydrator:   pullClient,
		SyncInterval:    30 * time.Millisecond,
		ReportRetryBase: 10 * time.Millisecond,
		Features:        dpmanager.FeatureToggles{GPUModeSwitch: true},
		Logger:          deviceplugin.NopLogger{},
	})
	if err != nil {
		t.Fatalf("dpmanager.NewModule: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		mgrMod.Wait()
	}()
	go func() { _ = mgrMod.Start(ctx) }()

	// Write a switch task via ControllerModule; ManagerModule pulls over HTTP and reports Terminated back over HTTP!
	st, err := ctrlMod.SubmitNodeGPUModeSwitch(ctx, clusterID, api.SwitchRequest{
		NodeName:   "cpu-only-node",
		TargetMode: api.GPUModeVGPU,
	})
	if err != nil {
		t.Fatalf("SubmitNodeGPUModeSwitch: %v", err)
	}

	waitUntil(t, 5*time.Second, "cpu-only-node Terminated via HTTPS pull bridge", func() bool {
		got, _ := ctrlMod.GetNodeSwitchStatus(ctx, clusterID, "cpu-only-node")
		return got != nil && got.TaskID == st.TaskID && got.Phase == api.PhaseTerminated && got.Reason == api.ReasonNonNvidiaGPU
	})

	// Verify 304 Not Modified short-circuit on HTTPPullClient when revision is unchanged.
	desired, err := ctrlMod.GetClusterDesiredState(ctx, clusterID)
	if err != nil || desired == nil {
		t.Fatalf("GetClusterDesiredState: %+v err=%v", desired, err)
	}
	_, changed, err := pullClient.PullDesiredState(ctx, clusterID, desired.Revision)
	if err != nil || changed {
		t.Fatalf("expected HTTP 304 unchanged pull, got changed=%v err=%v", changed, err)
	}
}
