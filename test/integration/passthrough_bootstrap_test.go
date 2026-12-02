package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sangfor/maas/internal/controller"
	"github.com/sangfor/maas/internal/manager"
	"github.com/sangfor/maas/internal/manager/bootstrap"
	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/internal/manager/reconciler"
	"github.com/sangfor/maas/pkg/api"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestEndToEndDefaultPassthroughBootstrapAndLifecycle(t *testing.T) {
	const adminToken = "e2e-admin-token"

	ctrlSvc := controller.NewService(controller.NewMemoryStore(), controller.NewHTTPDispatcher(nil))
	ctrlServer := httptest.NewServer(controller.NewServer(ctrlSvc, controller.ServerConfig{
		AuthToken: adminToken,
	}).Handler())
	defer ctrlServer.Close()

	callController := func(tb *testing.T, method, path string, body any) (*http.Response, []byte) {
		tb.Helper()
		var buf bytes.Buffer
		if body != nil {
			_ = json.NewEncoder(&buf).Encode(body)
		}
		req, err := http.NewRequest(method, ctrlServer.URL+path, &buf)
		if err != nil {
			tb.Fatalf("new request: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+adminToken)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			tb.Fatalf("http do: %v", err)
		}
		defer resp.Body.Close()
		var raw bytes.Buffer
		_, _ = raw.ReadFrom(resp.Body)
		return resp, raw.Bytes()
	}

	waitForBootstrapPhase := func(tb *testing.T, clusterID string, want api.PassthroughBootstrapPhase) api.PassthroughBootstrapStatus {
		tb.Helper()
		deadline := time.Now().Add(3 * time.Second)
		var last api.PassthroughBootstrapStatus
		for time.Now().Before(deadline) {
			resp, raw := callController(tb, http.MethodGet, "/api/v1/clusters/"+clusterID+"/passthrough-plugin", nil)
			if resp.StatusCode == http.StatusOK {
				_ = json.Unmarshal(raw, &last)
				if last.Phase == want {
					return last
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		tb.Fatalf("timed out waiting for cluster %q passthrough bootstrap phase %s; last=%+v", clusterID, want, last)
		return last
	}

	waitForSwitchPhase := func(tb *testing.T, clusterID, nodeName string, want api.SwitchPhase) api.SwitchStatus {
		tb.Helper()
		deadline := time.Now().Add(3 * time.Second)
		var last api.SwitchStatus
		for time.Now().Before(deadline) {
			resp, raw := callController(tb, http.MethodGet, "/api/v1/clusters/"+clusterID+"/nodes/"+nodeName+"/gpu-mode", nil)
			if resp.StatusCode == http.StatusOK {
				_ = json.Unmarshal(raw, &last)
				if last.Phase == want {
					return last
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		tb.Fatalf("timed out waiting for %s/%s switch phase %s; last=%+v", clusterID, nodeName, want, last)
		return last
	}

	// =========================================================================
	// Scenario 1: Fresh cluster auto-installs default nvidia-device-plugin,
	// reports Installing -> Ready, and then switches a node to vGPU across two
	// reconcile passes with delete-daemonset, preserving RuntimeClass=nvidia.
	// =========================================================================
	t.Run("fresh cluster installs default passthrough plugin then switches node to vGPU", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		const (
			clusterID    = "fresh-cluster-1"
			clusterToken = "fresh-cluster-1-token"
		)

		gpuNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "gpu-node-1",
				Labels: map[string]string{checker.LabelNvidiaGPUPresent: "true"},
			},
			Status: corev1.NodeStatus{
				Capacity:    corev1.ResourceList{},
				Allocatable: corev1.ResourceList{},
			},
		}
		kubeClient := fake.NewSimpleClientset(gpuNode)
		kubeClient.PrependReactor("create", "daemonsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
			ca := action.(k8stesting.CreateAction)
			ds := ca.GetObject().(*appsv1.DaemonSet).DeepCopy()
			if ds.Name == manifests.PassthroughDaemonSetName {
				ds.UID = types.UID("pt-ds-uid-1")
				ds.Generation = 1
				ds.Status.DesiredNumberScheduled = 1
				ds.Status.NumberReady = 0
				if err := kubeClient.Tracker().Add(ds); err != nil {
					return true, nil, err
				}
				return true, ds, nil
			}
			return false, nil, nil
		})

		reporter := manager.NewHTTPStatusReporter(ctrlServer.URL, clusterToken, ctrlServer.Client())
		rec := reconciler.New(kubeClient, reconciler.Config{RequeueInterval: 25 * time.Millisecond})
		worker := reconciler.NewWorker(rec, func(cbCtx context.Context, st api.SwitchStatus) {
			_ = reporter.Report(cbCtx, st)
		})
		bs := bootstrap.New(kubeClient, bootstrap.Config{
			ClusterID:        clusterID,
			Enabled:          true,
			RuntimeClassName: "nvidia",
			RequeueInterval:  25 * time.Millisecond,
		})
		bsRunner := bootstrap.NewRunner(bs, func(cbCtx context.Context, st api.PassthroughBootstrapStatus) error {
			return reporter.ReportPassthroughBootstrap(cbCtx, st)
		})
		bsRunner.CallbackRetryBase = 20 * time.Millisecond

		mgrServer := httptest.NewServer(manager.NewServer(worker, manager.ServerConfig{
			ClusterID:            clusterID,
			AuthToken:            clusterToken,
			PassthroughBootstrap: bsRunner,
		}).Handler())
		defer mgrServer.Close()

		resp, raw := callController(t, http.MethodPost, "/api/v1/clusters", api.ClusterRegistration{
			ClusterID:  clusterID,
			ManagerURL: mgrServer.URL,
			AuthToken:  clusterToken,
		})
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("register cluster failed: %d %s", resp.StatusCode, string(raw))
		}

		go worker.Run(ctx)
		go bsRunner.Run(ctx)
		defer func() {
			cancel()
			worker.Wait()
			bsRunner.Wait()
		}()

		// 1. Bootstrap creates passthrough DS and reports Installing.
		waitForBootstrapPhase(t, clusterID, api.PassthroughPhaseInstalling)

		ds, err := kubeClient.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.PassthroughDaemonSetName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("expected passthrough DS created: %v", err)
		}
		if ds.Spec.Template.Spec.RuntimeClassName == nil || *ds.Spec.Template.Spec.RuntimeClassName != "nvidia" {
			t.Fatalf("expected runtimeClassName=nvidia on bootstrapped DS")
		}
		if manifests.EnsureExcludeVGPUNodesAffinity(ds) {
			t.Fatalf("bootstrapped passthrough DS must already include vGPU exclusion affinity")
		}

		// 2. Simulate K8s scheduling nvidia-device-plugin pod, DS rollout complete, and kubelet advertising nvidia.com/gpu.
		_, err = kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "nvidia-device-plugin-ds-node1",
				Namespace: manifests.DefaultPluginNamespace,
				Labels:    map[string]string{manifests.PassthroughPodLabelKey: manifests.PassthroughPodLabelValue},
			},
			Spec:   corev1.PodSpec{NodeName: "gpu-node-1"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("create passthrough pod: %v", err)
		}
		ds.Status.ObservedGeneration = 1
		ds.Status.DesiredNumberScheduled = 1
		ds.Status.UpdatedNumberScheduled = 1
		ds.Status.NumberReady = 1
		ds.Status.NumberAvailable = 1
		_, _ = kubeClient.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).UpdateStatus(ctx, ds, metav1.UpdateOptions{})
		n, _ := kubeClient.CoreV1().Nodes().Get(ctx, "gpu-node-1", metav1.GetOptions{})
		n.Status.Capacity[checker.ResourceNvidiaGPU] = resource.MustParse("4")
		n.Status.Allocatable[checker.ResourceNvidiaGPU] = resource.MustParse("4")
		_, _ = kubeClient.CoreV1().Nodes().UpdateStatus(ctx, n, metav1.UpdateOptions{})

		stReady := waitForBootstrapPhase(t, clusterID, api.PassthroughPhaseReady)
		if !stReady.ManagedByMaas || stReady.ReadyNodes != 1 {
			t.Fatalf("unexpected Ready bootstrap status: %+v", stReady)
		}

		// 3. Switch gpu-node-1 from passthrough to vGPU using delete-daemonset.
		resp, raw = callController(t, http.MethodPost, "/api/v1/clusters/"+clusterID+"/nodes/gpu-node-1/gpu-mode", api.SwitchRequest{
			TargetMode:        api.GPUModeVGPU,
			UninstallStrategy: api.UninstallStrategyDeleteDaemonSet,
		})
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("expected 202 for switch, got %d %s", resp.StatusCode, string(raw))
		}

		// Deterministically wait for UninstallingOldPlugin so pass 1 completes deletion while
		// old pod is still alive, forcing pass 2 to rely on persisted inherited runtimeClassName!
		waitForSwitchPhase(t, clusterID, "gpu-node-1", api.PhaseUninstallingOldPlugin)

		if _, err := kubeClient.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.PassthroughDaemonSetName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected passthrough DS deleted by delete-daemonset")
		}

		// Simulate manager restart right in the window after delete-daemonset and before Volcano DS exists:
		// a brand-new Bootstrapper must NOT recreate the passthrough DS!
		restartedBS := bootstrap.New(kubeClient, bootstrap.Config{ClusterID: clusterID, Enabled: true})
		restartRes, err := restartedBS.Reconcile(ctx)
		if err != nil || restartRes.Status.Phase != api.PassthroughPhaseSkipped {
			t.Fatalf("restarted bootstrapper must skip after delete-daemonset; got %+v err=%v", restartRes.Status, err)
		}

		// Now evict old pod and bring up volcano pod.
		_ = kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Delete(ctx, "nvidia-device-plugin-ds-node1", metav1.DeleteOptions{})
		waitForSwitchPhase(t, clusterID, "gpu-node-1", api.PhaseVerifying)

		_, _ = kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "volcano-device-plugin-node1",
				Namespace: manifests.DefaultPluginNamespace,
				Labels:    map[string]string{manifests.VolcanoPodLabelKey: manifests.VolcanoPodLabelValue},
			},
			Spec: corev1.PodSpec{NodeName: "gpu-node-1"},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				Conditions: []corev1.PodCondition{
					{Type: corev1.PodReady, Status: corev1.ConditionTrue},
				},
			},
		}, metav1.CreateOptions{})
		n, _ = kubeClient.CoreV1().Nodes().Get(ctx, "gpu-node-1", metav1.GetOptions{})
		n.Status.Allocatable[checker.ResourceVolcanoVGPUNum] = resource.MustParse("40")
		_, _ = kubeClient.CoreV1().Nodes().UpdateStatus(ctx, n, metav1.UpdateOptions{})

		waitForSwitchPhase(t, clusterID, "gpu-node-1", api.PhaseSucceeded)

		// Confirm volcano DS deterministically inherited RuntimeClass=nvidia across the 2-pass delete-daemonset switch.
		vDS, err := kubeClient.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("expected volcano DS created: %v", err)
		}
		if vDS.Spec.Template.Spec.RuntimeClassName == nil || *vDS.Spec.Template.Spec.RuntimeClassName != "nvidia" {
			t.Fatalf("expected volcano DS to inherit runtimeClassName=nvidia across multi-pass delete-daemonset, got %v", vDS.Spec.Template.Spec.RuntimeClassName)
		}
		if _, err := kubeClient.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.PassthroughDaemonSetName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("passthrough DS must remain deleted and not be recreated by bootstrap")
		}
	})

	// =========================================================================
	// Scenario 2: Pre-existing custom passthrough DS is preserved untouched.
	// =========================================================================
	t.Run("pre-existing passthrough DaemonSet is preserved and reports AlreadyPresent", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		const (
			clusterID    = "existing-cluster-2"
			clusterToken = "existing-cluster-2-token"
		)

		existingDS := &appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      manifests.PassthroughDaemonSetName,
				Namespace: manifests.DefaultPluginNamespace,
			},
			Spec: appsv1.DaemonSetSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{
							{Name: "nvidia-device-plugin-ctr", Image: "private.registry/nvidia-plugin:v0.16.0"},
						},
					},
				},
			},
			Status: appsv1.DaemonSetStatus{DesiredNumberScheduled: 2, NumberReady: 2},
		}
		kubeClient := fake.NewSimpleClientset(existingDS)
		reporter := manager.NewHTTPStatusReporter(ctrlServer.URL, clusterToken, ctrlServer.Client())
		bsRunner := bootstrap.NewRunner(bootstrap.New(kubeClient, bootstrap.Config{
			ClusterID: clusterID,
			Enabled:   true,
		}), func(cbCtx context.Context, st api.PassthroughBootstrapStatus) error {
			return reporter.ReportPassthroughBootstrap(cbCtx, st)
		})

		resp, _ := callController(t, http.MethodPost, "/api/v1/clusters", api.ClusterRegistration{
			ClusterID:  clusterID,
			ManagerURL: "http://127.0.0.1:1",
			AuthToken:  clusterToken,
		})
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("register cluster failed: %d", resp.StatusCode)
		}

		go bsRunner.Run(ctx)
		defer func() {
			cancel()
			bsRunner.Wait()
		}()

		st := waitForBootstrapPhase(t, clusterID, api.PassthroughPhaseAlreadyPresent)
		if st.ManagedByMaas || st.Image != "private.registry/nvidia-plugin:v0.16.0" {
			t.Fatalf("unexpected AlreadyPresent status: %+v", st)
		}
	})

	// =========================================================================
	// Scenario 3: External GPU Operator plugin detected -> bootstrap Skipped AND
	// node switch terminates safely with ExternalPluginManaged leaving node intact.
	// =========================================================================
	t.Run("external GPU Operator plugin skips bootstrap and blocks unsafe vGPU switch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		const (
			clusterID    = "gpu-operator-cluster-3"
			clusterToken = "gpu-operator-cluster-3-token"
		)

		hostPathDir := corev1.HostPathDirectory
		gpuOpNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "gpu-op-node-1",
				Labels: map[string]string{checker.LabelNvidiaGPUPresent: "true"},
			},
			Status: corev1.NodeStatus{
				Capacity:    corev1.ResourceList{checker.ResourceNvidiaGPU: resource.MustParse("2")},
				Allocatable: corev1.ResourceList{checker.ResourceNvidiaGPU: resource.MustParse("2")},
			},
		}
		gpuOpPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "nvidia-device-plugin-daemonset-xyz",
				Namespace: "gpu-operator",
				Labels:    map[string]string{"app": "nvidia-device-plugin-daemonset"},
			},
			Spec: corev1.PodSpec{
				NodeName: "gpu-op-node-1",
				Containers: []corev1.Container{
					{
						Name:  "nvidia-device-plugin-ctr",
						Image: "nvcr.io/nvidia/k8s-device-plugin:v0.17.0",
						VolumeMounts: []corev1.VolumeMount{
							{Name: "device-plugin", MountPath: "/var/lib/kubelet/device-plugins"},
						},
					},
				},
				Volumes: []corev1.Volume{
					{
						Name: "device-plugin",
						VolumeSource: corev1.VolumeSource{
							HostPath: &corev1.HostPathVolumeSource{Path: "/var/lib/kubelet/device-plugins", Type: &hostPathDir},
						},
					},
				},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}

		kubeClient := fake.NewSimpleClientset(gpuOpNode, gpuOpPod)
		reporter := manager.NewHTTPStatusReporter(ctrlServer.URL, clusterToken, ctrlServer.Client())
		worker := reconciler.NewWorker(reconciler.New(kubeClient, reconciler.Config{RequeueInterval: 20 * time.Millisecond}), func(cbCtx context.Context, st api.SwitchStatus) {
			_ = reporter.Report(cbCtx, st)
		})
		bsRunner := bootstrap.NewRunner(bootstrap.New(kubeClient, bootstrap.Config{
			ClusterID: clusterID,
			Enabled:   true,
		}), func(cbCtx context.Context, st api.PassthroughBootstrapStatus) error {
			return reporter.ReportPassthroughBootstrap(cbCtx, st)
		})

		mgrServer := httptest.NewServer(manager.NewServer(worker, manager.ServerConfig{
			ClusterID:            clusterID,
			AuthToken:            clusterToken,
			PassthroughBootstrap: bsRunner,
		}).Handler())
		defer mgrServer.Close()

		resp, _ := callController(t, http.MethodPost, "/api/v1/clusters", api.ClusterRegistration{
			ClusterID:  clusterID,
			ManagerURL: mgrServer.URL,
			AuthToken:  clusterToken,
		})
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("register cluster failed: %d", resp.StatusCode)
		}

		go worker.Run(ctx)
		go bsRunner.Run(ctx)
		defer func() {
			cancel()
			worker.Wait()
			bsRunner.Wait()
		}()

		st := waitForBootstrapPhase(t, clusterID, api.PassthroughPhaseSkipped)
		if st.Reason != api.ReasonExternalPluginDetected {
			t.Fatalf("expected ExternalPluginDetected, got %+v", st)
		}

		// Attempting to switch gpu-op-node-1 while GPU Operator plugin is running must terminate safely.
		resp, raw := callController(t, http.MethodPost, "/api/v1/clusters/"+clusterID+"/nodes/gpu-op-node-1/gpu-mode", api.SwitchRequest{
			TargetMode: api.GPUModeVGPU,
		})
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("expected 202 for switch enqueue, got %d %s", resp.StatusCode, string(raw))
		}
		sw := waitForSwitchPhase(t, clusterID, "gpu-op-node-1", api.PhaseTerminated)
		if sw.Reason != api.ReasonExternalPluginManaged {
			t.Fatalf("expected ReasonExternalPluginManaged, got %+v", sw)
		}

		// Node must remain untouched (not cordoned, no mode label) and Volcano DS must not be installed.
		nodeAfter, _ := kubeClient.CoreV1().Nodes().Get(ctx, "gpu-op-node-1", metav1.GetOptions{})
		if nodeAfter.Spec.Unschedulable || nodeAfter.Labels[api.NodeGPUModeLabel] != "" {
			t.Fatalf("node must remain untouched when blocked by external plugin: unsched=%v labels=%v", nodeAfter.Spec.Unschedulable, nodeAfter.Labels)
		}
		if _, err := kubeClient.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("volcano DS must not be installed when external plugin owns the node")
		}
	})

	// =========================================================================
	// Scenario 4: Pure vGPU cluster restarting maas-manager -> Skipped.
	// =========================================================================
	t.Run("pure vGPU cluster skips passthrough install on manager restart", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		const (
			clusterID    = "vgpu-only-cluster-4"
			clusterToken = "vgpu-only-cluster-4-token"
		)

		kubeClient := fake.NewSimpleClientset(
			manifests.BuildVolcanoDaemonSet(manifests.DefaultPluginNamespace, ""),
			&corev1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name:   "gpu-node-vgpu",
					Labels: map[string]string{api.NodeGPUModeLabel: string(api.GPUModeVGPU)},
				},
			},
		)
		reporter := manager.NewHTTPStatusReporter(ctrlServer.URL, clusterToken, ctrlServer.Client())
		bsRunner := bootstrap.NewRunner(bootstrap.New(kubeClient, bootstrap.Config{
			ClusterID: clusterID,
			Enabled:   true,
		}), func(cbCtx context.Context, st api.PassthroughBootstrapStatus) error {
			return reporter.ReportPassthroughBootstrap(cbCtx, st)
		})

		resp, _ := callController(t, http.MethodPost, "/api/v1/clusters", api.ClusterRegistration{
			ClusterID:  clusterID,
			ManagerURL: "http://127.0.0.1:1",
			AuthToken:  clusterToken,
		})
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("register cluster failed: %d", resp.StatusCode)
		}

		go bsRunner.Run(ctx)
		defer func() {
			cancel()
			bsRunner.Wait()
		}()

		st := waitForBootstrapPhase(t, clusterID, api.PassthroughPhaseSkipped)
		if st.Reason != api.ReasonVGPUOnlyCluster {
			t.Fatalf("expected VGPUOnlyCluster, got %+v", st)
		}
	})

	// =========================================================================
	// Scenario 5: Manager starts and settles to Ready BEFORE cluster registration;
	// once registered, controller still receives Ready via retry/pull recovery.
	// =========================================================================
	t.Run("manager starting before cluster registration still delivers Ready status once registered", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		const (
			clusterID    = "late-registered-cluster-5"
			clusterToken = "late-registered-cluster-5-token"
		)

		kubeClient := fake.NewSimpleClientset()
		kubeClient.PrependReactor("create", "daemonsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
			ca := action.(k8stesting.CreateAction)
			ds := ca.GetObject().(*appsv1.DaemonSet).DeepCopy()
			ds.UID = types.UID("pt-ds-uid-5")
			ds.Generation = 1
			ds.Status.ObservedGeneration = 1
			ds.Status.DesiredNumberScheduled = 1
			ds.Status.UpdatedNumberScheduled = 1
			ds.Status.NumberReady = 1
			ds.Status.NumberAvailable = 1
			if err := kubeClient.Tracker().Add(ds); err != nil {
				return true, nil, err
			}
			return true, ds, nil
		})

		reporter := manager.NewHTTPStatusReporter(ctrlServer.URL, clusterToken, ctrlServer.Client())
		reporter.MaxRetries = 1
		bsRunner := bootstrap.NewRunner(bootstrap.New(kubeClient, bootstrap.Config{
			ClusterID: clusterID,
			Enabled:   true,
		}), func(cbCtx context.Context, st api.PassthroughBootstrapStatus) error {
			return reporter.ReportPassthroughBootstrap(cbCtx, st)
		})
		bsRunner.CallbackRetryBase = 25 * time.Millisecond
		bsRunner.CallbackRetryMax = 50 * time.Millisecond

		mgrServer := httptest.NewServer(manager.NewServer(nil, manager.ServerConfig{
			ClusterID:            clusterID,
			AuthToken:            clusterToken,
			PassthroughBootstrap: bsRunner,
		}).Handler())
		defer mgrServer.Close()

		// Start manager BEFORE registering the cluster in controller!
		go bsRunner.Run(ctx)
		defer func() {
			cancel()
			bsRunner.Wait()
		}()

		// Wait until manager settles to Ready (its initial callback receives 401 from controller).
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if st, ok := bsRunner.GetStatus(); ok && st.Phase == api.PassthroughPhaseReady {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		time.Sleep(50 * time.Millisecond)

		// Now register the cluster in controller -> controller must obtain Ready!
		resp, raw := callController(t, http.MethodPost, "/api/v1/clusters", api.ClusterRegistration{
			ClusterID:  clusterID,
			ManagerURL: mgrServer.URL,
			AuthToken:  clusterToken,
		})
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("register late cluster failed: %d %s", resp.StatusCode, string(raw))
		}

		st := waitForBootstrapPhase(t, clusterID, api.PassthroughPhaseReady)
		if !st.ManagedByMaas || st.ReadyNodes != 1 {
			t.Fatalf("expected Ready 1/1 for late-registered cluster, got %+v", st)
		}
	})
}
