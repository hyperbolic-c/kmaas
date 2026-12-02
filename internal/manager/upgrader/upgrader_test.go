package upgrader

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func makeVolcanoPod(name, nodeName, image, configHash string, ready bool) *corev1.Pod {
	condStatus := corev1.ConditionFalse
	if ready {
		condStatus = corev1.ConditionTrue
	}
	annotations := map[string]string{}
	if configHash != "" {
		annotations[manifests.AnnotationDeviceConfigHash] = configHash
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   manifests.DefaultPluginNamespace,
			Labels:      map[string]string{manifests.VolcanoPodLabelKey: manifests.VolcanoPodLabelValue},
			Annotations: annotations,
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
				{Type: corev1.PodReady, Status: condStatus},
			},
		},
	}
}

func makeRunningVLLMPod(name, nodeName string) *corev1.Pod {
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

func TestUpgraderDoesNotInstallOnPurePassthroughCluster(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	u := New(client, Config{ClusterID: "c1", RequeueInterval: 10 * time.Millisecond})

	res, err := u.Reconcile(ctx, api.PluginUpgradeSpec{
		Image: "repo/volcano:v1.13.0",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status.Phase != api.PluginPhaseNotInstalled {
		t.Fatalf("expected NotInstalled when volcano DS absent, got %+v", res.Status)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("expected no requeue when NotInstalled")
	}
	if _, err := client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("upgrader must NEVER install volcano DS on pure passthrough cluster")
	}
}

func TestUpgraderRollingUpgradeProtectsRunningVLLM(t *testing.T) {
	ctx := context.Background()
	oldImage := "docker.io/projecthami/volcano-vgpu-device-plugin:v1.12.0"
	newImage := "docker.io/projecthami/volcano-vgpu-device-plugin:v1.13.0"

	ds := manifests.BuildVolcanoDaemonSet(manifests.DefaultPluginNamespace, oldImage)
	// Simulate legacy non-atomic postStart command on pre-upgrade cluster.
	ds.Spec.Template.Spec.Containers[0].Lifecycle.PostStart.Exec.Command = []string{
		"/bin/sh", "-c", "cp -f /k8s-vgpu/lib/nvidia/* /usr/local/vgpu/",
	}
	ds.Generation = 1
	ds.Status.ObservedGeneration = 1
	ds.Status.DesiredNumberScheduled = 2
	ds.Status.UpdatedNumberScheduled = 2
	ds.Status.NumberReady = 2

	oldHash := manifests.DeviceConfigHash(manifests.BuildVolcanoDeviceConfigMap(manifests.DefaultPluginNamespace))
	pod1 := makeVolcanoPod("volcano-1", "gpu-node-1", oldImage, oldHash, true)
	pod2 := makeVolcanoPod("volcano-2", "gpu-node-2", oldImage, oldHash, true)
	vllmPod := makeRunningVLLMPod("vllm-qwen-0", "gpu-node-1")

	client := fake.NewSimpleClientset(ds, manifests.BuildVolcanoDeviceConfigMap(manifests.DefaultPluginNamespace), pod1, pod2, vllmPod)
	u := New(client, Config{ClusterID: "c1", RequeueInterval: 20 * time.Millisecond})

	spec := api.PluginUpgradeSpec{
		ClusterID:      "c1",
		Image:          newImage,
		Strategy:       api.PluginUpgradeStrategyRolling,
		MaxUnavailable: 1,
	}

	// Pass 1: updates DS to newImage + atomic postStart + RollingUpdate(maxUnavailable=1) -> Upgrading.
	res1, err := u.Reconcile(ctx, spec)
	if err != nil {
		t.Fatalf("pass 1 error: %v", err)
	}
	if res1.Status.Phase != api.PluginPhaseUpgrading || res1.RequeueAfter == 0 {
		t.Fatalf("expected Upgrading with requeue, got %+v", res1)
	}

	updatedDS, _ := client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{})
	if updatedDS.Spec.Template.Spec.Containers[0].Image != newImage {
		t.Fatalf("expected DS updated to %s, got %s", newImage, updatedDS.Spec.Template.Spec.Containers[0].Image)
	}
	postCmd := updatedDS.Spec.Template.Spec.Containers[0].Lifecycle.PostStart.Exec.Command[2]
	if !strings.Contains(postCmd, "mv -f") {
		t.Fatalf("expected postStart upgraded to atomic mv -f, got %q", postCmd)
	}
	if updatedDS.Spec.UpdateStrategy.RollingUpdate == nil || updatedDS.Spec.UpdateStrategy.RollingUpdate.MaxUnavailable.IntVal != 1 {
		t.Fatalf("expected maxUnavailable=1, got %+v", updatedDS.Spec.UpdateStrategy)
	}

	// Verify running vLLM pod was NEVER deleted or modified.
	if _, err := client.CoreV1().Pods("inference").Get(ctx, "vllm-qwen-0", metav1.GetOptions{}); err != nil {
		t.Fatalf("running vLLM pod must never be touched during rolling upgrade: %v", err)
	}

	// Simulate Kubernetes DaemonSet rolling update completing on both nodes.
	_ = client.CoreV1().Pods(manifests.DefaultPluginNamespace).Delete(ctx, pod1.Name, metav1.DeleteOptions{})
	_ = client.CoreV1().Pods(manifests.DefaultPluginNamespace).Delete(ctx, pod2.Name, metav1.DeleteOptions{})
	_, _ = client.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, makeVolcanoPod("volcano-1-new", "gpu-node-1", newImage, oldHash, true), metav1.CreateOptions{})
	_, _ = client.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, makeVolcanoPod("volcano-2-new", "gpu-node-2", newImage, oldHash, true), metav1.CreateOptions{})

	// Pass 2: all pods on new image & Ready -> UpToDate.
	res2, err := u.Reconcile(ctx, spec)
	if err != nil {
		t.Fatalf("pass 2 error: %v", err)
	}
	if res2.Status.Phase != api.PluginPhaseUpToDate || res2.RequeueAfter != 0 {
		t.Fatalf("expected UpToDate with no requeue, got %+v", res2)
	}
	if res2.Status.UpdatedNodes != 2 || res2.Status.ReadyNodes != 2 {
		t.Fatalf("expected 2/2 updated & ready nodes, got %+v", res2.Status)
	}
}

func TestUpgraderOnDeleteIdleDefersBusyVLLMNodeAndUpgradesIdleFirst(t *testing.T) {
	ctx := context.Background()
	oldImage := "docker.io/projecthami/volcano-vgpu-device-plugin:v1.12.0"
	newImage := "docker.io/projecthami/volcano-vgpu-device-plugin:v2.0.0"

	ds := manifests.BuildVolcanoDaemonSet(manifests.DefaultPluginNamespace, oldImage)
	hash := manifests.DeviceConfigHash(manifests.BuildVolcanoDeviceConfigMap(manifests.DefaultPluginNamespace))

	podBusy := makeVolcanoPod("volcano-busy", "gpu-node-vllm", oldImage, hash, true)
	podIdle := makeVolcanoPod("volcano-idle", "gpu-node-idle", oldImage, hash, true)
	vllmPod := makeRunningVLLMPod("vllm-llama-0", "gpu-node-vllm")

	client := fake.NewSimpleClientset(ds, manifests.BuildVolcanoDeviceConfigMap(manifests.DefaultPluginNamespace), podBusy, podIdle, vllmPod)
	u := New(client, Config{ClusterID: "c1", RequeueInterval: 20 * time.Millisecond})

	spec := api.PluginUpgradeSpec{
		ClusterID:      "c1",
		Image:          newImage,
		Strategy:       api.PluginUpgradeStrategyOnDeleteIdle,
		MaxUnavailable: 1,
	}

	// Pass 1: DS set to OnDelete; idle node plugin pod deleted, busy vLLM node plugin pod untouched!
	res1, err := u.Reconcile(ctx, spec)
	if err != nil {
		t.Fatalf("pass 1 error: %v", err)
	}
	if res1.Status.Phase != api.PluginPhaseUpgrading {
		t.Fatalf("expected Upgrading while idle node is recreating, got %+v", res1.Status)
	}
	if _, err := client.CoreV1().Pods(manifests.DefaultPluginNamespace).Get(ctx, podIdle.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected idle node outdated plugin pod to be deleted for recreation")
	}
	if _, err := client.CoreV1().Pods(manifests.DefaultPluginNamespace).Get(ctx, podBusy.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("busy vLLM node plugin pod must NOT be deleted while vLLM is running: %v", err)
	}

	// Simulate DaemonSet controller recreating idle node's plugin pod on newImage.
	_, _ = client.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, makeVolcanoPod("volcano-idle-new", "gpu-node-idle", newImage, hash, true), metav1.CreateOptions{})

	// Pass 2: idle node is upgraded; only busy vLLM node remains -> WaitingForIdleNodes.
	res2, err := u.Reconcile(ctx, spec)
	if err != nil {
		t.Fatalf("pass 2 error: %v", err)
	}
	if res2.Status.Phase != api.PluginPhaseWaitingForIdleNodes {
		t.Fatalf("expected WaitingForIdleNodes, got %+v", res2.Status)
	}
	if len(res2.Status.DeferredBusyNodes) != 1 || res2.Status.DeferredBusyNodes[0] != "gpu-node-vllm" {
		t.Fatalf("expected DeferredBusyNodes=[gpu-node-vllm], got %v", res2.Status.DeferredBusyNodes)
	}

	// Simulate vLLM pod completing (Succeeded).
	vllmPod.Status.Phase = corev1.PodSucceeded
	_, _ = client.CoreV1().Pods("inference").UpdateStatus(ctx, vllmPod, metav1.UpdateOptions{})

	// Pass 3: gpu-node-vllm is now idle -> its outdated plugin pod is deleted for upgrade.
	res3, err := u.Reconcile(ctx, spec)
	if err != nil {
		t.Fatalf("pass 3 error: %v", err)
	}
	if res3.Status.Phase != api.PluginPhaseUpgrading {
		t.Fatalf("expected Upgrading once vLLM finished, got %+v", res3.Status)
	}
	if _, err := client.CoreV1().Pods(manifests.DefaultPluginNamespace).Get(ctx, podBusy.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected gpu-node-vllm plugin pod deleted now that node is idle")
	}

	// Simulate new plugin pod Ready on gpu-node-vllm.
	_, _ = client.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, makeVolcanoPod("volcano-busy-new", "gpu-node-vllm", newImage, hash, true), metav1.CreateOptions{})

	// Pass 4: all nodes up-to-date -> UpToDate.
	res4, err := u.Reconcile(ctx, spec)
	if err != nil {
		t.Fatalf("pass 4 error: %v", err)
	}
	if res4.Status.Phase != api.PluginPhaseUpToDate {
		t.Fatalf("expected UpToDate, got %+v", res4.Status)
	}
}
