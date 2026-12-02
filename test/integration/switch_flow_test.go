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
	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/internal/manager/reconciler"
	"github.com/sangfor/maas/pkg/api"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestEndToEndControllerToManagerSwitchFlows(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	const (
		adminToken   = "e2e-controller-admin-token"
		clusterToken = "e2e-cluster-1-distinct-token"
		clusterID    = "gpu-cluster-1"
	)

	// 1. Start maas-controller (management cluster) with its own admin token.
	ctrlSvc := controller.NewService(controller.NewMemoryStore(), controller.NewHTTPDispatcher(nil))
	ctrlServer := httptest.NewServer(controller.NewServer(ctrlSvc, controller.ServerConfig{
		AuthToken: adminToken,
	}).Handler())
	defer ctrlServer.Close()

	// 2. Seed fake compute-cluster Kubernetes objects.
	// Deliberately omit NFD/GFD labels on gpu-node-idle to verify C1: mid-switch capacity drop to 0 still succeeds.
	nvidiaIdleNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gpu-node-idle",
		},
		Status: corev1.NodeStatus{
			Capacity:    corev1.ResourceList{checker.ResourceNvidiaGPU: resource.MustParse("2")},
			Allocatable: corev1.ResourceList{checker.ResourceNvidiaGPU: resource.MustParse("2")},
		},
	}
	nvidiaBusyNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "gpu-node-busy",
			Labels: map[string]string{checker.LabelNvidiaGPUPresent: "true"},
		},
		Status: corev1.NodeStatus{
			Capacity:    corev1.ResourceList{checker.ResourceNvidiaGPU: resource.MustParse("2")},
			Allocatable: corev1.ResourceList{checker.ResourceNvidiaGPU: resource.MustParse("2")},
		},
	}
	amdNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "amd-node-1",
			Labels: map[string]string{"feature.node.kubernetes.io/pci-1002.present": "true"},
		},
		Status: corev1.NodeStatus{
			Capacity: corev1.ResourceList{corev1.ResourceName("amd.com/gpu"): resource.MustParse("4")},
		},
	}
	passthroughDS := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      manifests.PassthroughDaemonSetName,
			Namespace: manifests.DefaultPluginNamespace,
		},
		Spec: appsv1.DaemonSetSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{manifests.PassthroughPodLabelKey: manifests.PassthroughPodLabelValue},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{manifests.PassthroughPodLabelKey: manifests.PassthroughPodLabelValue},
				},
			},
		},
	}
	oldPluginPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "nvidia-device-plugin-idle",
			Namespace: manifests.DefaultPluginNamespace,
			Labels:    map[string]string{manifests.PassthroughPodLabelKey: manifests.PassthroughPodLabelValue},
		},
		Spec:   corev1.PodSpec{NodeName: "gpu-node-idle"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	busyWorkloadPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "vllm-0",
			Namespace: "ai",
		},
		Spec: corev1.PodSpec{
			NodeName: "gpu-node-busy",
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

	kubeClient := fake.NewSimpleClientset(nvidiaIdleNode, nvidiaBusyNode, amdNode, passthroughDS, oldPluginPod, busyWorkloadPod)

	// 3. Start maas-manager using distinct per-cluster token (proves C4 per-cluster callback auth works).
	reporter := manager.NewHTTPStatusReporter(ctrlServer.URL, clusterToken, ctrlServer.Client())
	rec := reconciler.New(kubeClient, reconciler.Config{RequeueInterval: 25 * time.Millisecond})
	worker := reconciler.NewWorker(rec, func(cbCtx context.Context, st api.SwitchStatus) {
		_ = reporter.Report(cbCtx, st)
	})
	go worker.Run(ctx)
	defer func() {
		cancel()
		worker.Wait()
	}()

	mgrServer := httptest.NewServer(manager.NewServer(worker, manager.ServerConfig{
		ClusterID: clusterID,
		AuthToken: clusterToken,
	}).Handler())
	defer mgrServer.Close()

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

	waitForPhase := func(nodeName string, wantPhase api.SwitchPhase) api.SwitchStatus {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		var last api.SwitchStatus
		for time.Now().Before(deadline) {
			resp, raw := callController(http.MethodGet, "/api/v1/clusters/"+clusterID+"/nodes/"+nodeName+"/gpu-mode", nil)
			if resp.StatusCode == http.StatusOK {
				_ = json.Unmarshal(raw, &last)
				if last.Phase == wantPhase {
					return last
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for node %q phase %s; last=%+v", nodeName, wantPhase, last)
		return last
	}

	// Register the GPU compute cluster in maas-controller with its own distinct token.
	resp, raw := callController(http.MethodPost, "/api/v1/clusters", api.ClusterRegistration{
		ClusterID:  clusterID,
		ManagerURL: mgrServer.URL,
		AuthToken:  clusterToken,
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("register cluster failed: %d %s", resp.StatusCode, string(raw))
	}

	// Scenario A: Non-NVIDIA node terminates immediately with NonNvidiaGPU.
	resp, _ = callController(http.MethodPost, "/api/v1/clusters/"+clusterID+"/nodes/amd-node-1/gpu-mode", api.SwitchRequest{
		TargetMode: api.GPUModeVGPU,
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 for amd-node-1, got %d", resp.StatusCode)
	}
	stAMD := waitForPhase("amd-node-1", api.PhaseTerminated)
	if stAMD.Reason != api.ReasonNonNvidiaGPU {
		t.Fatalf("expected NonNvidiaGPU, got %+v", stAMD)
	}

	// Scenario B: Occupied NVIDIA GPU node terminates with GPUInUse and rolls back temporary cordon.
	resp, _ = callController(http.MethodPost, "/api/v1/clusters/"+clusterID+"/nodes/gpu-node-busy/gpu-mode", api.SwitchRequest{
		TargetMode: api.GPUModeVGPU,
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 for gpu-node-busy, got %d", resp.StatusCode)
	}
	stBusy := waitForPhase("gpu-node-busy", api.PhaseTerminated)
	if stBusy.Reason != api.ReasonGPUInUse || len(stBusy.OccupyingPods) != 1 || stBusy.OccupyingPods[0] != "ai/vllm-0" {
		t.Fatalf("expected GPUInUse with ai/vllm-0, got %+v", stBusy)
	}
	busyAfter, _ := kubeClient.CoreV1().Nodes().Get(ctx, "gpu-node-busy", metav1.GetOptions{})
	if busyAfter.Spec.Unschedulable {
		t.Fatalf("gpu-node-busy temporary cordon must be rolled back on GPUInUse")
	}

	// Scenario C: Idle NVIDIA passthrough node without NFD labels completes full switch to Volcano vGPU.
	resp, _ = callController(http.MethodPost, "/api/v1/clusters/"+clusterID+"/nodes/gpu-node-idle/gpu-mode", api.SwitchRequest{
		TargetMode: api.GPUModeVGPU,
		VGPUConfig: &api.VGPUConfig{DeviceSplitCount: 10, DeviceMemoryScaling: 1.2},
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 for gpu-node-idle, got %d", resp.StatusCode)
	}

	waitForPhase("gpu-node-idle", api.PhaseUninstallingOldPlugin)

	// Duplicate in-flight switch request for gpu-node-idle must be rejected by manager with 409 (controller returns 502).
	dupReq, _ := http.NewRequest(http.MethodPost, mgrServer.URL+"/api/v1/nodes/gpu-node-idle/gpu-mode",
		bytes.NewBufferString(`{"targetMode":"vgpu"}`))
	dupReq.Header.Set("Authorization", "Bearer "+clusterToken)
	dupReq.Header.Set("Content-Type", "application/json")
	dupResp, err := http.DefaultClient.Do(dupReq)
	if err != nil {
		t.Fatalf("duplicate request failed: %v", err)
	}
	dupResp.Body.Close()
	if dupResp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for duplicate in-flight switch, got %d", dupResp.StatusCode)
	}

	// Simulate DaemonSet controller evicting old nvidia-device-plugin pod AND kubelet zeroing nvidia.com/gpu.
	if err := kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Delete(ctx, oldPluginPod.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete old plugin pod: %v", err)
	}
	midNode, _ := kubeClient.CoreV1().Nodes().Get(ctx, "gpu-node-idle", metav1.GetOptions{})
	midNode.Status.Capacity[checker.ResourceNvidiaGPU] = resource.MustParse("0")
	midNode.Status.Allocatable[checker.ResourceNvidiaGPU] = resource.MustParse("0")
	_, _ = kubeClient.CoreV1().Nodes().UpdateStatus(ctx, midNode, metav1.UpdateOptions{})

	// Must proceed to Verifying (not self-terminate as NonNvidiaGPU).
	waitForPhase("gpu-node-idle", api.PhaseVerifying)

	// Simulate volcano-device-plugin Pod becoming Ready and node reporting volcano.sh/vgpu-number.
	if _, err := kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "volcano-device-plugin-idle",
			Namespace: manifests.DefaultPluginNamespace,
			Labels:    map[string]string{manifests.VolcanoPodLabelKey: manifests.VolcanoPodLabelValue},
		},
		Spec: corev1.PodSpec{NodeName: "gpu-node-idle"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create volcano pod: %v", err)
	}
	n, err := kubeClient.CoreV1().Nodes().Get(ctx, "gpu-node-idle", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get gpu-node-idle: %v", err)
	}
	n.Status.Allocatable[checker.ResourceVolcanoVGPUNum] = resource.MustParse("20")
	if _, err := kubeClient.CoreV1().Nodes().UpdateStatus(ctx, n, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update node status: %v", err)
	}

	stDone := waitForPhase("gpu-node-idle", api.PhaseSucceeded)
	if stDone.Reason != api.ReasonSwitchSucceeded || stDone.CurrentMode != api.GPUModeVGPU {
		t.Fatalf("unexpected final status: %+v", stDone)
	}

	finalNode, _ := kubeClient.CoreV1().Nodes().Get(ctx, "gpu-node-idle", metav1.GetOptions{})
	if finalNode.Spec.Unschedulable || finalNode.Labels[api.NodeGPUModeLabel] != string(api.GPUModeVGPU) {
		t.Fatalf("unexpected final node state: unschedulable=%v labels=%v", finalNode.Spec.Unschedulable, finalNode.Labels)
	}
}
