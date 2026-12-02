package reconciler

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func newNvidiaPassthroughNode(name string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Labels: map[string]string{
				checker.LabelNvidiaGPUPresent: "true",
			},
		},
		Status: corev1.NodeStatus{
			Capacity: corev1.ResourceList{
				checker.ResourceNvidiaGPU: resource.MustParse("2"),
			},
			Allocatable: corev1.ResourceList{
				checker.ResourceNvidiaGPU: resource.MustParse("2"),
			},
		},
	}
}

func newPassthroughDaemonSet() *appsv1.DaemonSet {
	return &appsv1.DaemonSet{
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
}

func newPassthroughPod(nodeName string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "nvidia-device-plugin-pod-" + nodeName,
			Namespace: manifests.DefaultPluginNamespace,
			Labels:    map[string]string{manifests.PassthroughPodLabelKey: manifests.PassthroughPodLabelValue},
		},
		Spec: corev1.PodSpec{NodeName: nodeName},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}
}

func newReadyVolcanoPod(nodeName string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "volcano-device-plugin-pod-" + nodeName,
			Namespace: manifests.DefaultPluginNamespace,
			Labels:    map[string]string{manifests.VolcanoPodLabelKey: manifests.VolcanoPodLabelValue},
		},
		Spec: corev1.PodSpec{NodeName: nodeName},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
	}
}

func TestReconcilerTerminatesOnNonNvidiaNode(t *testing.T) {
	ctx := context.Background()
	amdNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "amd-node-1",
			Labels: map[string]string{"feature.node.kubernetes.io/pci-1002.present": "true"},
		},
		Status: corev1.NodeStatus{
			Capacity: corev1.ResourceList{
				corev1.ResourceName("amd.com/gpu"): resource.MustParse("4"),
			},
		},
	}
	client := fake.NewSimpleClientset(amdNode, newPassthroughDaemonSet())
	rec := New(client, Config{RequeueInterval: 10 * time.Millisecond})

	res, err := rec.Reconcile(ctx, api.SwitchRequest{
		TaskID:     "t-1",
		NodeName:   "amd-node-1",
		TargetMode: api.GPUModeVGPU,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status.Phase != api.PhaseTerminated || res.Status.Reason != api.ReasonNonNvidiaGPU {
		t.Fatalf("expected Terminated/%s, got %s/%s", api.ReasonNonNvidiaGPU, res.Status.Phase, res.Status.Reason)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("expected no requeue, got %v", res.RequeueAfter)
	}

	node, _ := client.CoreV1().Nodes().Get(ctx, "amd-node-1", metav1.GetOptions{})
	if node.Spec.Unschedulable || node.Labels[api.NodeGPUModeLabel] != "" {
		t.Fatalf("non-nvidia node should not be modified: unschedulable=%v labels=%v", node.Spec.Unschedulable, node.Labels)
	}
}

type assertCordonedOccupancyChecker struct {
	client     *fake.Clientset
	pods       []string
	sawCordon  bool
}

func (a *assertCordonedOccupancyChecker) FindOccupyingPods(ctx context.Context, nodeName string) ([]string, error) {
	n, err := a.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	a.sawCordon = n.Spec.Unschedulable
	return a.pods, nil
}

func TestReconcilerCordonsBeforeOccupancyCheckAndRollsBackOnGPUInUse(t *testing.T) {
	ctx := context.Background()
	node := newNvidiaPassthroughNode("gpu-node-1")
	client := fake.NewSimpleClientset(node, newPassthroughDaemonSet(), newPassthroughPod("gpu-node-1"))

	occ := &assertCordonedOccupancyChecker{
		client: client,
		pods:   []string{"default/llm-infer-0"},
	}
	rec := New(client, Config{RequeueInterval: 10 * time.Millisecond, Occupancy: occ})

	res, err := rec.Reconcile(ctx, api.SwitchRequest{
		TaskID:     "t-2",
		NodeName:   "gpu-node-1",
		TargetMode: api.GPUModeVGPU,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !occ.sawCordon {
		t.Fatalf("expected node to be cordoned BEFORE occupancy check to prevent TOCTOU race")
	}
	if res.Status.Phase != api.PhaseTerminated || res.Status.Reason != api.ReasonGPUInUse {
		t.Fatalf("expected Terminated/%s, got %s/%s", api.ReasonGPUInUse, res.Status.Phase, res.Status.Reason)
	}
	if len(res.Status.OccupyingPods) != 1 || res.Status.OccupyingPods[0] != "default/llm-infer-0" {
		t.Fatalf("unexpected occupying pods: %v", res.Status.OccupyingPods)
	}

	// Verify temporary cordon was rolled back cleanly and passthrough DS was untouched.
	after, _ := client.CoreV1().Nodes().Get(ctx, "gpu-node-1", metav1.GetOptions{})
	if after.Spec.Unschedulable {
		t.Fatalf("temporary cordon must be rolled back when terminated with GPUInUse")
	}
	if _, ok := after.Annotations[annotationCordonedBySwitch]; ok {
		t.Fatalf("temporary cordon annotation must be cleaned up on rollback")
	}
	ds, _ := client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.PassthroughDaemonSetName, metav1.GetOptions{})
	if ds.Spec.Template.Spec.Affinity != nil {
		t.Fatalf("passthrough daemonset should not be patched when GPU is in use")
	}
}

func TestReconcilerContinuesMidSwitchWhenNvidiaCapacityDropsWithoutNFDLabels(t *testing.T) {
	ctx := context.Background()
	// Node has NO NFD/GFD labels — only Capacity["nvidia.com/gpu"] = 2 initially.
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "static-nvidia-node"},
		Status: corev1.NodeStatus{
			Capacity:    corev1.ResourceList{checker.ResourceNvidiaGPU: resource.MustParse("2")},
			Allocatable: corev1.ResourceList{checker.ResourceNvidiaGPU: resource.MustParse("2")},
		},
	}
	oldPod := newPassthroughPod("static-nvidia-node")
	client := fake.NewSimpleClientset(node, newPassthroughDaemonSet(), oldPod)
	rec := New(client, Config{RequeueInterval: 10 * time.Millisecond})

	req := api.SwitchRequest{TaskID: "t-c1", NodeName: "static-nvidia-node", TargetMode: api.GPUModeVGPU}
	res1, err := rec.Reconcile(ctx, req)
	if err != nil || res1.Status.Phase != api.PhaseUninstallingOldPlugin {
		t.Fatalf("pass 1 failed: err=%v res=%+v", err, res1)
	}

	// Simulate eviction of nvidia-device-plugin AND kubelet zeroing nvidia.com/gpu capacity/allocatable.
	_ = client.CoreV1().Pods(manifests.DefaultPluginNamespace).Delete(ctx, oldPod.Name, metav1.DeleteOptions{})
	n, _ := client.CoreV1().Nodes().Get(ctx, "static-nvidia-node", metav1.GetOptions{})
	n.Status.Capacity[checker.ResourceNvidiaGPU] = resource.MustParse("0")
	n.Status.Allocatable[checker.ResourceNvidiaGPU] = resource.MustParse("0")
	_, _ = client.CoreV1().Nodes().UpdateStatus(ctx, n, metav1.UpdateOptions{})

	// Pass 2 must NOT self-terminate with NonNvidiaGPU; it must install volcano stack and enter Verifying.
	res2, err := rec.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("pass 2 unexpected error: %v", err)
	}
	if res2.Status.Phase != api.PhaseVerifying {
		t.Fatalf("expected Verifying even after nvidia.com/gpu dropped to 0 mid-switch, got %+v", res2.Status)
	}
}

func TestReconcilerFullSwitchNodeScopedFlowAndNoOpConfigMapChurn(t *testing.T) {
	ctx := context.Background()
	node := newNvidiaPassthroughNode("gpu-node-1")
	ds := newPassthroughDaemonSet()
	rc := "nvidia"
	ds.Spec.Template.Spec.RuntimeClassName = &rc
	oldPod := newPassthroughPod("gpu-node-1")
	client := fake.NewSimpleClientset(node, ds, oldPod)

	var cmUpdates atomic.Int32
	client.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		cmUpdates.Add(1)
		return false, nil, nil
	})

	rec := New(client, Config{RequeueInterval: 50 * time.Millisecond})
	req := api.SwitchRequest{
		TaskID:            "t-3",
		ClusterID:         "cluster-gpu-1",
		NodeName:          "gpu-node-1",
		TargetMode:        api.GPUModeVGPU,
		UninstallStrategy: api.UninstallStrategyNodeScoped,
		VGPUConfig: &api.VGPUConfig{
			DeviceSplitCount:    8,
			DeviceMemoryScaling: 1.5,
		},
	}

	// Pass 1: checks pass -> cordon + switching -> patch passthrough DS -> wait for old pod.
	res1, err := rec.Reconcile(ctx, req)
	if err != nil || res1.Status.Phase != api.PhaseUninstallingOldPlugin || res1.RequeueAfter == 0 {
		t.Fatalf("pass 1 unexpected: err=%v res=%+v", err, res1)
	}

	// Delete old plugin pod.
	_ = client.CoreV1().Pods(manifests.DefaultPluginNamespace).Delete(ctx, oldPod.Name, metav1.DeleteOptions{})

	// Pass 2: installs volcano stack (inheriting RuntimeClassName=nvidia) -> Verifying.
	res2, err := rec.Reconcile(ctx, req)
	if err != nil || res2.Status.Phase != api.PhaseVerifying {
		t.Fatalf("pass 2 unexpected: err=%v res=%+v", err, res2)
	}

	volcanoDS, err := client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected volcano daemonset created: %v", err)
	}
	if volcanoDS.Spec.Template.Spec.RuntimeClassName == nil || *volcanoDS.Spec.Template.Spec.RuntimeClassName != "nvidia" {
		t.Fatalf("expected volcano daemonset to inherit runtimeClassName=nvidia, got %v", volcanoDS.Spec.Template.Spec.RuntimeClassName)
	}

	// Pass 2b (another poll during Verifying): must NOT call ConfigMap Update again when config.json is unchanged.
	res2b, err := rec.Reconcile(ctx, req)
	if err != nil || res2b.Status.Phase != api.PhaseVerifying {
		t.Fatalf("pass 2b unexpected: err=%v res=%+v", err, res2b)
	}
	if cmUpdates.Load() != 0 {
		t.Fatalf("expected 0 redundant ConfigMap updates when config.json is unchanged, got %d", cmUpdates.Load())
	}

	// Terminating volcano pod must NOT satisfy readiness.
	terminatingPod := newReadyVolcanoPod("gpu-node-1")
	now := metav1.Now()
	terminatingPod.DeletionTimestamp = &now
	_, _ = client.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, terminatingPod, metav1.CreateOptions{})
	n2, _ := client.CoreV1().Nodes().Get(ctx, "gpu-node-1", metav1.GetOptions{})
	n2.Status.Allocatable[checker.ResourceVolcanoVGPUNum] = resource.MustParse("16")
	_, _ = client.CoreV1().Nodes().UpdateStatus(ctx, n2, metav1.UpdateOptions{})

	res2c, err := rec.Reconcile(ctx, req)
	if err != nil || res2c.Status.Phase != api.PhaseVerifying {
		t.Fatalf("terminating volcano pod must not satisfy readiness, got err=%v res=%+v", err, res2c)
	}

	// Replace with non-terminating Ready pod.
	_ = client.CoreV1().Pods(manifests.DefaultPluginNamespace).Delete(ctx, terminatingPod.Name, metav1.DeleteOptions{})
	_, _ = client.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, newReadyVolcanoPod("gpu-node-1"), metav1.CreateOptions{})

	// Pass 3: verification passes -> node uncordoned -> Succeeded.
	res3, err := rec.Reconcile(ctx, req)
	if err != nil || res3.Status.Phase != api.PhaseSucceeded || res3.Status.CurrentMode != api.GPUModeVGPU {
		t.Fatalf("pass 3 unexpected: err=%v res=%+v", err, res3)
	}

	n3, _ := client.CoreV1().Nodes().Get(ctx, "gpu-node-1", metav1.GetOptions{})
	if n3.Spec.Unschedulable {
		t.Fatalf("expected node uncordoned after successful switch")
	}
	if _, exists := n3.Annotations[annotationCordonedBySwitch]; exists {
		t.Fatalf("expected temporary cordon annotation cleaned up")
	}
	cm, _ := client.CoreV1().ConfigMaps(manifests.DefaultPluginNamespace).Get(ctx, manifests.VolcanoNodeConfigMapName, metav1.GetOptions{})
	var nodeCfg manifests.VolcanoNodeConfigFile
	_ = json.Unmarshal([]byte(cm.Data["config.json"]), &nodeCfg)
	if len(nodeCfg.NodeConfig) != 1 || nodeCfg.NodeConfig[0].DeviceSplitCount != 8 {
		t.Fatalf("unexpected volcano node config: %+v", nodeCfg)
	}
}

func TestReconcilerDeleteDaemonSetStrategyAndMultiNodeGuard(t *testing.T) {
	ctx := context.Background()

	t.Run("refuses delete-daemonset when other passthrough NVIDIA nodes exist", func(t *testing.T) {
		node1 := newNvidiaPassthroughNode("gpu-node-1")
		node2 := newNvidiaPassthroughNode("gpu-node-2")
		client := fake.NewSimpleClientset(node1, node2, newPassthroughDaemonSet())

		rec := New(client, Config{RequeueInterval: 50 * time.Millisecond})
		res, err := rec.Reconcile(ctx, api.SwitchRequest{
			NodeName:          "gpu-node-1",
			TargetMode:        api.GPUModeVGPU,
			UninstallStrategy: api.UninstallStrategyDeleteDaemonSet,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Status.Phase != api.PhaseTerminated || res.Status.Reason != api.ReasonUnsupportedTransition {
			t.Fatalf("expected Terminated/%s when other passthrough nodes exist, got %+v", api.ReasonUnsupportedTransition, res.Status)
		}
		if _, err := client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.PassthroughDaemonSetName, metav1.GetOptions{}); err != nil {
			t.Fatalf("passthrough daemonset must NOT be deleted when other passthrough nodes exist: %v", err)
		}
	})

	t.Run("deletes daemonset when no other passthrough NVIDIA nodes exist", func(t *testing.T) {
		node := newNvidiaPassthroughNode("gpu-node-1")
		client := fake.NewSimpleClientset(node, newPassthroughDaemonSet())

		rec := New(client, Config{RequeueInterval: 50 * time.Millisecond})
		res, err := rec.Reconcile(ctx, api.SwitchRequest{
			NodeName:          "gpu-node-1",
			TargetMode:        api.GPUModeVGPU,
			UninstallStrategy: api.UninstallStrategyDeleteDaemonSet,
		})
		if err != nil || res.Status.Phase != api.PhaseVerifying {
			t.Fatalf("expected Verifying, got err=%v res=%+v", err, res)
		}

		_, err = client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.PassthroughDaemonSetName, metav1.GetOptions{})
		if !apierrors.IsNotFound(err) {
			t.Fatalf("expected passthrough daemonset deleted, got err=%v", err)
		}
	})
}

func TestReconcilerTimeoutAndRetryOnConflict(t *testing.T) {
	ctx := context.Background()

	t.Run("fails terminally with SwitchTimeout when switch exceeds deadline", func(t *testing.T) {
		now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
		node := newNvidiaPassthroughNode("gpu-node-1")
		oldPod := newPassthroughPod("gpu-node-1")
		client := fake.NewSimpleClientset(node, newPassthroughDaemonSet(), oldPod)

		rec := New(client, Config{
			RequeueInterval: 10 * time.Millisecond,
			SwitchTimeout:   5 * time.Minute,
			Clock:           func() time.Time { return now },
		})

		req := api.SwitchRequest{TaskID: "t-timeout", NodeName: "gpu-node-1", TargetMode: api.GPUModeVGPU}
		res1, err := rec.Reconcile(ctx, req)
		if err != nil || res1.Status.Phase != api.PhaseUninstallingOldPlugin {
			t.Fatalf("expected UninstallingOldPlugin, got err=%v res=%+v", err, res1)
		}

		// Advance clock past SwitchTimeout.
		now = now.Add(6 * time.Minute)
		res2, err := rec.Reconcile(ctx, req)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res2.Status.Phase != api.PhaseFailed || res2.Status.Reason != api.ReasonSwitchTimeout {
			t.Fatalf("expected Failed/%s, got %+v", api.ReasonSwitchTimeout, res2.Status)
		}
		if res2.RequeueAfter != 0 {
			t.Fatalf("timed out switch must not requeue")
		}
	})

	t.Run("retries 409 Conflict on Node Update and ConfigMap AlreadyExists race", func(t *testing.T) {
		node := newNvidiaPassthroughNode("gpu-node-1")
		client := fake.NewSimpleClientset(node)

		var nodeConflicts atomic.Int32
		client.PrependReactor("update", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if nodeConflicts.Add(1) == 1 {
				return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "nodes"}, "gpu-node-1", errors.New("stale rv"))
			}
			return false, nil, nil
		})

		var cmRaced atomic.Int32
		client.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
			createAction := action.(k8stesting.CreateAction)
			cm := createAction.GetObject().(*corev1.ConfigMap)
			if cm.Name == manifests.VolcanoNodeConfigMapName && cmRaced.Add(1) == 1 {
				// Simulate another concurrent node switch creating the ConfigMap first!
				otherCM, _ := manifests.BuildVolcanoNodeConfigMap(manifests.DefaultPluginNamespace, nil, "gpu-node-other", api.VGPUConfig{
					OperatingMode: "hami-core", DeviceSplitCount: 10, DeviceMemoryScaling: 1.0, MIGStrategy: "none",
				})
				_ = client.Tracker().Add(otherCM)
				return true, nil, apierrors.NewAlreadyExists(schema.GroupResource{Resource: "configmaps"}, cm.Name)
			}
			return false, nil, nil
		})

		rec := New(client, Config{RequeueInterval: 10 * time.Millisecond})
		res, err := rec.Reconcile(ctx, api.SwitchRequest{NodeName: "gpu-node-1", TargetMode: api.GPUModeVGPU})
		if err != nil || res.Status.Phase != api.PhaseVerifying {
			t.Fatalf("expected Verifying after conflict/race recovery, got err=%v res=%+v", err, res)
		}

		// Both gpu-node-other and gpu-node-1 must be present in config.json!
		cm, err := client.CoreV1().ConfigMaps(manifests.DefaultPluginNamespace).Get(ctx, manifests.VolcanoNodeConfigMapName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get node configmap failed: %v", err)
		}
		var parsed manifests.VolcanoNodeConfigFile
		_ = json.Unmarshal([]byte(cm.Data["config.json"]), &parsed)
		if len(parsed.NodeConfig) != 2 {
			t.Fatalf("expected 2 merged node entries after AlreadyExists race, got %+v", parsed.NodeConfig)
		}
	})
}

func TestReconcilerPreservesPreExistingAdminCordon(t *testing.T) {
	ctx := context.Background()
	node := newNvidiaPassthroughNode("gpu-node-1")
	node.Spec.Unschedulable = true // Already cordoned by admin.
	node.Status.Allocatable[checker.ResourceVolcanoVGPUNum] = resource.MustParse("20")
	client := fake.NewSimpleClientset(node, newReadyVolcanoPod("gpu-node-1"))

	rec := New(client, Config{RequeueInterval: 50 * time.Millisecond})
	res, err := rec.Reconcile(ctx, api.SwitchRequest{
		NodeName:   "gpu-node-1",
		TargetMode: api.GPUModeVGPU,
	})
	if err != nil || res.Status.Phase != api.PhaseSucceeded {
		t.Fatalf("expected Succeeded, got err=%v res=%+v", err, res)
	}

	updated, _ := client.CoreV1().Nodes().Get(ctx, "gpu-node-1", metav1.GetOptions{})
	if !updated.Spec.Unschedulable {
		t.Fatalf("pre-existing admin cordon must be preserved")
	}
}

func TestReconcilerIdempotentWhenAlreadyInVGPUMode(t *testing.T) {
	ctx := context.Background()
	node := newNvidiaPassthroughNode("gpu-node-1")
	node.Labels[api.NodeGPUModeLabel] = string(api.GPUModeVGPU)
	node.Status.Allocatable[checker.ResourceVolcanoVGPUNum] = resource.MustParse("20")

	vgpuPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "vgpu-workload"},
		Spec: corev1.PodSpec{
			NodeName: "gpu-node-1",
			Containers: []corev1.Container{
				{
					Name: "app",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{checker.ResourceVolcanoVGPUNum: resource.MustParse("1")},
					},
				},
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	client := fake.NewSimpleClientset(node, newReadyVolcanoPod("gpu-node-1"), vgpuPod)
	rec := New(client, Config{})

	res, err := rec.Reconcile(ctx, api.SwitchRequest{
		NodeName:   "gpu-node-1",
		TargetMode: api.GPUModeVGPU,
	})
	if err != nil || res.Status.Phase != api.PhaseSucceeded || res.Status.Reason != api.ReasonAlreadyInTargetMode {
		t.Fatalf("expected Succeeded/%s, got err=%v res=%+v", api.ReasonAlreadyInTargetMode, err, res)
	}
}

func TestReconcilerEdgeCases(t *testing.T) {
	ctx := context.Background()

	t.Run("unsupported transition terminates", func(t *testing.T) {
		rec := New(fake.NewSimpleClientset(), Config{})
		res, err := rec.Reconcile(ctx, api.SwitchRequest{
			NodeName:   "gpu-node-1",
			TargetMode: api.GPUModePassthrough,
		})
		if err != nil || res.Status.Phase != api.PhaseTerminated || res.Status.Reason != api.ReasonUnsupportedTransition {
			t.Fatalf("expected Terminated/%s, got err=%v res=%+v", api.ReasonUnsupportedTransition, err, res)
		}
	})

	t.Run("missing node terminates with NodeNotFound", func(t *testing.T) {
		rec := New(fake.NewSimpleClientset(), Config{})
		res, err := rec.Reconcile(ctx, api.SwitchRequest{
			NodeName:   "ghost-node",
			TargetMode: api.GPUModeVGPU,
		})
		if err != nil || res.Status.Phase != api.PhaseTerminated || res.Status.Reason != api.ReasonNodeNotFound {
			t.Fatalf("expected Terminated/%s, got err=%v res=%+v", api.ReasonNodeNotFound, err, res)
		}
	})

	t.Run("guards pre-existing unlabeled volcano daemonset with nodeAffinity without evicting existing vgpu nodes", func(t *testing.T) {
		node := newNvidiaPassthroughNode("gpu-node-1")
		existingVolcanoDS := manifests.BuildVolcanoDaemonSet(manifests.DefaultPluginNamespace, "")
		existingVolcanoDS.Spec.Template.Spec.NodeSelector = nil

		client := fake.NewSimpleClientset(node, existingVolcanoDS)
		rec := New(client, Config{RequeueInterval: 10 * time.Millisecond})

		res, err := rec.Reconcile(ctx, api.SwitchRequest{
			NodeName:   "gpu-node-1",
			TargetMode: api.GPUModeVGPU,
		})
		if err != nil || res.Status.Phase != api.PhaseVerifying {
			t.Fatalf("expected Verifying, got err=%v res=%+v", err, res)
		}
		ds, _ := client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{})
		if ds.Spec.Template.Spec.NodeSelector != nil {
			t.Fatalf("pre-existing volcano DS must not get strict nodeSelector that evicts unlabeled vGPU nodes")
		}
		if ds.Spec.Template.Spec.Affinity == nil || ds.Spec.Template.Spec.Affinity.NodeAffinity == nil {
			t.Fatalf("expected nodeAffinity guard on pre-existing volcano DS")
		}
	})
}
