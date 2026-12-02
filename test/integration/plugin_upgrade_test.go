package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sangfor/maas/internal/controller"
	"github.com/sangfor/maas/internal/manager"
	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/internal/manager/reconciler"
	"github.com/sangfor/maas/internal/manager/upgrader"
	"github.com/sangfor/maas/pkg/api"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func makePluginPodForTest(name, nodeName, image, configHash string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   manifests.DefaultPluginNamespace,
			Labels:      map[string]string{manifests.VolcanoPodLabelKey: manifests.VolcanoPodLabelValue},
			Annotations: map[string]string{manifests.AnnotationDeviceConfigHash: configHash},
		},
		Spec: corev1.PodSpec{
			NodeName: nodeName,
			Containers: []corev1.Container{
				{Name: "volcano-device-plugin", Image: image},
				{Name: "monitor", Image: image},
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
	}
}

func makeVLLMPodForTest(name, nodeName string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "inference",
		},
		Spec: corev1.PodSpec{
			NodeName: nodeName,
			Containers: []corev1.Container{
				{
					Name: "vllm",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{
							checker.ResourceVolcanoVGPUNum: resource.MustParse("1"),
							checker.ResourceVolcanoVGPUMem: resource.MustParse("16384"),
						},
					},
				},
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
}

func TestEndToEndZeroDowntimePluginUpgradeDuringVLLM(t *testing.T) {
	const (
		adminToken    = "ctrl-admin-secret"
		cluster1Token = "cluster1-mgr-secret"
		cluster2Token = "cluster2-mgr-secret"
		cluster3Token = "cluster3-mgr-secret"
	)

	ctrlSvc := controller.NewService(controller.NewMemoryStore(), controller.NewHTTPDispatcher(nil))
	ctrlServer := httptest.NewServer(controller.NewServer(ctrlSvc, controller.ServerConfig{
		AuthToken: adminToken,
	}).Handler())
	defer ctrlServer.Close()

	callController := func(method, path string, body any) (*http.Response, []byte) {
		t.Helper()
		var buf bytes.Buffer
		if body != nil {
			_ = json.NewEncoder(&buf).Encode(body)
		}
		req, err := http.NewRequest(method, ctrlServer.URL+path, &buf)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+adminToken)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("http do: %v", err)
		}
		defer resp.Body.Close()
		var raw bytes.Buffer
		_, _ = raw.ReadFrom(resp.Body)
		return resp, raw.Bytes()
	}

	waitForUpgradePhase := func(clusterID string, want api.PluginUpgradePhase) api.PluginUpgradeStatus {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		var last api.PluginUpgradeStatus
		for time.Now().Before(deadline) {
			resp, raw := callController(http.MethodGet, "/api/v1/clusters/"+clusterID+"/plugin-upgrade", nil)
			if resp.StatusCode == http.StatusOK {
				_ = json.Unmarshal(raw, &last)
				if last.Phase == want {
					return last
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for cluster %q plugin upgrade phase %s; last=%+v", clusterID, want, last)
		return last
	}

	// =========================================================================
	// Scenario 1: Upgrading maas-manager (new --volcano-image) automatically
	// rolls out volcano-device-plugin with atomic libvgpu.so replacement while
	// vLLM is running uninterrupted.
	// =========================================================================
	t.Run("manager startup auto-rolls volcano-device-plugin without interrupting vLLM", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())

		oldImage := "docker.io/projecthami/volcano-vgpu-device-plugin:v1.12.0"
		newImage := "docker.io/projecthami/volcano-vgpu-device-plugin:v1.13.0"
		deviceCM := manifests.BuildVolcanoDeviceConfigMap(manifests.DefaultPluginNamespace)
		hash := manifests.DeviceConfigHash(deviceCM)

		ds := manifests.BuildVolcanoDaemonSet(manifests.DefaultPluginNamespace, oldImage)
		ds.Spec.Template.Spec.Containers[0].Lifecycle.PostStart.Exec.Command = []string{
			"/bin/sh", "-c", "cp -f /k8s-vgpu/lib/nvidia/* /usr/local/vgpu/",
		}
		oldPod := makePluginPodForTest("volcano-1", "gpu-node-vllm", oldImage, hash)
		vllmPod := makeVLLMPodForTest("vllm-qwen-0", "gpu-node-vllm")

		kubeClient := fake.NewSimpleClientset(ds, deviceCM, oldPod, vllmPod)

		reporter := manager.NewHTTPStatusReporter(ctrlServer.URL, cluster1Token, ctrlServer.Client())
		pluginUpgrader := upgrader.New(kubeClient, upgrader.Config{
			ClusterID:       "gpu-cluster-1",
			RequeueInterval: 25 * time.Millisecond,
		})
		upgradeCtrl := upgrader.NewController(kubeClient, pluginUpgrader, manifests.DefaultPluginNamespace, api.PluginUpgradeSpec{
			ClusterID:      "gpu-cluster-1",
			Image:          newImage,
			Strategy:       api.PluginUpgradeStrategyRolling,
			MaxUnavailable: 1,
		}, func(cbCtx context.Context, st api.PluginUpgradeStatus) {
			_ = reporter.ReportPluginUpgrade(cbCtx, st)
		})

		worker := reconciler.NewWorker(reconciler.New(kubeClient, reconciler.Config{}), nil)
		mgrServer := httptest.NewServer(manager.NewServer(worker, manager.ServerConfig{
			ClusterID:      "gpu-cluster-1",
			AuthToken:      cluster1Token,
			PluginUpgrader: upgradeCtrl,
		}).Handler())
		defer mgrServer.Close()

		// Register cluster BEFORE starting upgraded manager so startup callbacks authenticate.
		resp, raw := callController(http.MethodPost, "/api/v1/clusters", api.ClusterRegistration{
			ClusterID:  "gpu-cluster-1",
			ManagerURL: mgrServer.URL,
			AuthToken:  cluster1Token,
		})
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("register cluster-1 failed: %d %s", resp.StatusCode, string(raw))
		}

		go upgradeCtrl.Run(ctx)
		defer func() {
			cancel()
			upgradeCtrl.Wait()
		}()

		// Upgraded maas-manager automatically detects old DS and reports Upgrading.
		waitForUpgradePhase("gpu-cluster-1", api.PluginPhaseUpgrading)

		// Verify DS updated with atomic postStart + maxUnavailable=1 and vLLM pod untouched.
		gotDS, _ := kubeClient.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{})
		if gotDS.Spec.Template.Spec.Containers[0].Image != newImage {
			t.Fatalf("expected DS image %s, got %s", newImage, gotDS.Spec.Template.Spec.Containers[0].Image)
		}
		if !strings.Contains(gotDS.Spec.Template.Spec.Containers[0].Lifecycle.PostStart.Exec.Command[2], "mv -f") {
			t.Fatalf("expected atomic mv -f in postStart")
		}
		if _, err := kubeClient.CoreV1().Pods("inference").Get(ctx, "vllm-qwen-0", metav1.GetOptions{}); err != nil {
			t.Fatalf("vLLM pod must remain running untouched: %v", err)
		}

		// Simulate K8s DaemonSet Controller completing rolling pod replacement.
		_ = kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Delete(ctx, oldPod.Name, metav1.DeleteOptions{})
		_, _ = kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx,
			makePluginPodForTest("volcano-1-v13", "gpu-node-vllm", newImage, hash), metav1.CreateOptions{})

		st := waitForUpgradePhase("gpu-cluster-1", api.PluginPhaseUpToDate)
		if st.DesiredImage != newImage || st.ReadyNodes != 1 {
			t.Fatalf("unexpected UpToDate status: %+v", st)
		}
	})

	// =========================================================================
	// Scenario 2: on-delete-idle upgrades idle node immediately and defers
	// busy vLLM node until vLLM finishes.
	// =========================================================================
	t.Run("controller-triggered on-delete-idle defers busy vLLM node until idle", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())

		oldImage := "docker.io/projecthami/volcano-vgpu-device-plugin:v1.13.0"
		newImage := "docker.io/projecthami/volcano-vgpu-device-plugin:v2.0.0"
		deviceCM := manifests.BuildVolcanoDeviceConfigMap(manifests.DefaultPluginNamespace)
		hash := manifests.DeviceConfigHash(deviceCM)

		ds := manifests.BuildVolcanoDaemonSet(manifests.DefaultPluginNamespace, oldImage)
		podIdle := makePluginPodForTest("volcano-idle", "gpu-node-idle", oldImage, hash)
		podBusy := makePluginPodForTest("volcano-busy", "gpu-node-vllm", oldImage, hash)
		vllmPod := makeVLLMPodForTest("vllm-deepseek-0", "gpu-node-vllm")

		kubeClient := fake.NewSimpleClientset(ds, deviceCM, podIdle, podBusy, vllmPod)

		reporter := manager.NewHTTPStatusReporter(ctrlServer.URL, cluster2Token, ctrlServer.Client())
		pluginUpgrader := upgrader.New(kubeClient, upgrader.Config{
			ClusterID:       "gpu-cluster-2",
			RequeueInterval: 25 * time.Millisecond,
		})
		upgradeCtrl := upgrader.NewController(kubeClient, pluginUpgrader, manifests.DefaultPluginNamespace, api.PluginUpgradeSpec{
			ClusterID: "gpu-cluster-2",
			Image:     oldImage,
			Strategy:  api.PluginUpgradeStrategyRolling,
		}, func(cbCtx context.Context, st api.PluginUpgradeStatus) {
			_ = reporter.ReportPluginUpgrade(cbCtx, st)
		})

		worker := reconciler.NewWorker(reconciler.New(kubeClient, reconciler.Config{}), nil)
		mgrServer := httptest.NewServer(manager.NewServer(worker, manager.ServerConfig{
			ClusterID:      "gpu-cluster-2",
			AuthToken:      cluster2Token,
			PluginUpgrader: upgradeCtrl,
		}).Handler())
		defer mgrServer.Close()

		resp, _ := callController(http.MethodPost, "/api/v1/clusters", api.ClusterRegistration{
			ClusterID:  "gpu-cluster-2",
			ManagerURL: mgrServer.URL,
			AuthToken:  cluster2Token,
		})
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("register cluster-2 failed: %d", resp.StatusCode)
		}

		go upgradeCtrl.Run(ctx)
		defer func() {
			cancel()
			upgradeCtrl.Wait()
		}()

		waitForUpgradePhase("gpu-cluster-2", api.PluginPhaseUpToDate)

		// Trigger major upgrade with on-delete-idle from maas-controller.
		resp, raw := callController(http.MethodPost, "/api/v1/clusters/gpu-cluster-2/plugin-upgrade", api.PluginUpgradeSpec{
			Image:          newImage,
			Strategy:       api.PluginUpgradeStrategyOnDeleteIdle,
			MaxUnavailable: 1,
		})
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("expected 202 for plugin-upgrade, got %d %s", resp.StatusCode, string(raw))
		}

		// Wait until idle node's old pod is deleted while busy node's pod remains untouched.
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			_, err := kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Get(ctx, podIdle.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if _, err := kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Get(ctx, podBusy.Name, metav1.GetOptions{}); err != nil {
			t.Fatalf("busy vLLM node plugin pod must NOT be deleted: %v", err)
		}

		// Recreate idle node plugin pod on v2.0.0 -> controller observes WaitingForIdleNodes.
		_, _ = kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx,
			makePluginPodForTest("volcano-idle-v2", "gpu-node-idle", newImage, hash), metav1.CreateOptions{})

		waiting := waitForUpgradePhase("gpu-cluster-2", api.PluginPhaseWaitingForIdleNodes)
		if len(waiting.DeferredBusyNodes) != 1 || waiting.DeferredBusyNodes[0] != "gpu-node-vllm" {
			t.Fatalf("expected DeferredBusyNodes=[gpu-node-vllm], got %+v", waiting)
		}

		// Finish vLLM pod -> manager automatically deletes busy node's old plugin pod.
		vllmPod.Status.Phase = corev1.PodSucceeded
		_, _ = kubeClient.CoreV1().Pods("inference").UpdateStatus(ctx, vllmPod, metav1.UpdateOptions{})

		deadline = time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			_, err := kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Get(ctx, podBusy.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}

		_, _ = kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx,
			makePluginPodForTest("volcano-busy-v2", "gpu-node-vllm", newImage, hash), metav1.CreateOptions{})

		done := waitForUpgradePhase("gpu-cluster-2", api.PluginPhaseUpToDate)
		if done.ReadyNodes != 2 || done.DesiredImage != newImage {
			t.Fatalf("expected 2/2 UpToDate on v2.0.0, got %+v", done)
		}
	})

	// =========================================================================
	// Scenario 3: Pure passthrough cluster (no volcano DS) reports NotInstalled
	// and never installs vGPU plugin prematurely on manager upgrade.
	// =========================================================================
	t.Run("pure passthrough cluster reports NotInstalled on manager upgrade", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())

		kubeClient := fake.NewSimpleClientset()
		reporter := manager.NewHTTPStatusReporter(ctrlServer.URL, cluster3Token, ctrlServer.Client())
		pluginUpgrader := upgrader.New(kubeClient, upgrader.Config{
			ClusterID:       "gpu-cluster-3",
			RequeueInterval: 25 * time.Millisecond,
		})
		upgradeCtrl := upgrader.NewController(kubeClient, pluginUpgrader, manifests.DefaultPluginNamespace, api.PluginUpgradeSpec{
			ClusterID: "gpu-cluster-3",
			Image:     "docker.io/projecthami/volcano-vgpu-device-plugin:v1.13.0",
		}, func(cbCtx context.Context, st api.PluginUpgradeStatus) {
			_ = reporter.ReportPluginUpgrade(cbCtx, st)
		})

		resp, _ := callController(http.MethodPost, "/api/v1/clusters", api.ClusterRegistration{
			ClusterID:  "gpu-cluster-3",
			ManagerURL: "http://127.0.0.1:1",
			AuthToken:  cluster3Token,
		})
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("register cluster-3 failed: %d", resp.StatusCode)
		}

		go upgradeCtrl.Run(ctx)
		defer func() {
			cancel()
			upgradeCtrl.Wait()
		}()

		st := waitForUpgradePhase("gpu-cluster-3", api.PluginPhaseNotInstalled)
		if st.Phase != api.PluginPhaseNotInstalled {
			t.Fatalf("expected NotInstalled, got %+v", st)
		}
		if _, err := kubeClient.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("must not install volcano DS on pure passthrough cluster")
		}
	})
}
