package bootstrap

import (
	"context"
	"errors"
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
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func attachReadyOnCreateReactor(client *fake.Clientset, desired int32) {
	client.PrependReactor("create", "daemonsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca := action.(k8stesting.CreateAction)
		ds := ca.GetObject().(*appsv1.DaemonSet).DeepCopy()
		ds.UID = types.UID("ds-uid-1")
		ds.Generation = 1
		ds.Status.ObservedGeneration = 1
		ds.Status.DesiredNumberScheduled = desired
		ds.Status.UpdatedNumberScheduled = desired
		ds.Status.NumberReady = desired
		ds.Status.NumberAvailable = desired
		if err := client.Tracker().Add(ds); err != nil {
			return true, nil, err
		}
		return true, ds, nil
	})
}

func TestBootstrapperReconcile(t *testing.T) {
	ctx := context.Background()

	t.Run("disabled returns settled Disabled without touching cluster", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		b := New(client, Config{
			ClusterID: "gpu-cluster-1",
			Enabled:   false,
		})

		res, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Status.Phase != api.PassthroughPhaseDisabled || res.Status.Reason != api.ReasonBootstrapDisabled {
			t.Fatalf("unexpected status: %+v", res.Status)
		}
		if res.RequeueAfter != 0 {
			t.Fatalf("expected no requeue when disabled, got %v", res.RequeueAfter)
		}
		if _, err := client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.PassthroughDaemonSetName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected no passthrough DS created when disabled")
		}
	})

	t.Run("4-step rollout: create -> observed 0 targets -> target joins -> GPU resources verified -> Ready", func(t *testing.T) {
		gpuNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: "gpu-node-1",
				Labels: map[string]string{
					checker.LabelNvidiaGPUPresent: "true",
					"gpu":                         "nvidia",
				},
			},
			Status: corev1.NodeStatus{
				Capacity:    corev1.ResourceList{},
				Allocatable: corev1.ResourceList{},
			},
		}
		client := fake.NewSimpleClientset(gpuNode)
		client.PrependReactor("create", "daemonsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
			ca := action.(k8stesting.CreateAction)
			ds := ca.GetObject().(*appsv1.DaemonSet).DeepCopy()
			ds.UID = types.UID("ds-uid-fresh")
			ds.Generation = 1
			ds.Status.ObservedGeneration = 0
			if err := client.Tracker().Add(ds); err != nil {
				return true, nil, err
			}
			return true, ds, nil
		})

		b := New(client, Config{
			ClusterID:        "gpu-cluster-1",
			Enabled:          true,
			Image:            "registry.local/nvidia/k8s-device-plugin:v0.17.0",
			RuntimeClassName: "nvidia",
			NodeSelector:     map[string]string{"gpu": "nvidia"},
			RequeueInterval:  50 * time.Millisecond,
		})

		// Step 1: Create DS -> Generation=1, ObservedGeneration=0 -> Installing.
		res1, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("step 1 error: %v", err)
		}
		if res1.Status.Phase != api.PassthroughPhaseInstalling || !res1.Status.ManagedByMaas || res1.RequeueAfter != 50*time.Millisecond {
			t.Fatalf("expected Installing requeue on unobserved DS, got %+v requeue=%v", res1.Status, res1.RequeueAfter)
		}

		// Step 2: Controller observes DS with 0 target nodes -> MUST NOT mark Ready 0/0.
		ds, _ := client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.PassthroughDaemonSetName, metav1.GetOptions{})
		ds.Status.ObservedGeneration = 1
		ds.Status.DesiredNumberScheduled = 0
		_, _ = client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).UpdateStatus(ctx, ds, metav1.UpdateOptions{})

		res2, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("step 2 error: %v", err)
		}
		if res2.Status.Phase != api.PassthroughPhaseInstalling || res2.Status.Reason != api.ReasonWaitingForTargetNodes {
			t.Fatalf("expected Installing/WaitingForTargetNodes on 0 desired nodes, got %+v", res2.Status)
		}

		// Step 3: Target node scheduled, pods Ready & Available, BUT gpu-node-1 still reports 0 nvidia.com/gpu (e.g. bad RuntimeClass).
		ds.Status.DesiredNumberScheduled = 1
		ds.Status.UpdatedNumberScheduled = 1
		ds.Status.NumberReady = 1
		ds.Status.NumberAvailable = 1
		_, _ = client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).UpdateStatus(ctx, ds, metav1.UpdateOptions{})

		res3, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("step 3 error: %v", err)
		}
		if res3.Status.Phase != api.PassthroughPhaseInstalling || res3.Status.Reason != api.ReasonWaitingForGPUResources {
			t.Fatalf("expected Installing/WaitingForGPUResources when GPU allocatable is 0, got %+v", res3.Status)
		}

		// Step 4: Kubelet advertises nvidia.com/gpu on gpu-node-1 -> converges to Ready!
		n, _ := client.CoreV1().Nodes().Get(ctx, "gpu-node-1", metav1.GetOptions{})
		n.Status.Allocatable[checker.ResourceNvidiaGPU] = resource.MustParse("2")
		_, _ = client.CoreV1().Nodes().UpdateStatus(ctx, n, metav1.UpdateOptions{})

		res4, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("step 4 error: %v", err)
		}
		if res4.Status.Phase != api.PassthroughPhaseReady || res4.Status.ReadyNodes != 1 || res4.RequeueAfter != 0 {
			t.Fatalf("expected Ready 1/1 with no requeue, got %+v requeue=%v", res4.Status, res4.RequeueAfter)
		}
	})

	t.Run("manager restart resumes rollout tracking for MaaS-managed DS instead of settling as AlreadyPresent", func(t *testing.T) {
		managedDS := manifests.BuildPassthroughDaemonSet(manifests.PassthroughOptions{})
		managedDS.UID = types.UID("ds-uid-restart")
		managedDS.Generation = 1
		managedDS.Status.ObservedGeneration = 1
		managedDS.Status.DesiredNumberScheduled = 2
		managedDS.Status.UpdatedNumberScheduled = 2
		managedDS.Status.NumberReady = 1
		managedDS.Status.NumberAvailable = 1

		client := fake.NewSimpleClientset(managedDS)
		// Fresh Bootstrapper instance simulating a restarted maas-manager.
		b := New(client, Config{
			ClusterID:       "gpu-cluster-1",
			Enabled:         true,
			RequeueInterval: 20 * time.Millisecond,
		})

		res1, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("reconcile error: %v", err)
		}
		if res1.Status.Phase != api.PassthroughPhaseInstalling || !res1.Status.ManagedByMaas || res1.RequeueAfter == 0 {
			t.Fatalf("restarted manager must resume tracking MaaS-owned Installing DS, got %+v requeue=%v", res1.Status, res1.RequeueAfter)
		}

		managedDS.Status.NumberReady = 2
		managedDS.Status.NumberAvailable = 2
		_, _ = client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).UpdateStatus(ctx, managedDS, metav1.UpdateOptions{})

		res2, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("reconcile 2 error: %v", err)
		}
		if res2.Status.Phase != api.PassthroughPhaseReady || res2.Status.ReadyNodes != 2 {
			t.Fatalf("expected Ready 2/2 after rollout finishes, got %+v", res2.Status)
		}
	})

	t.Run("pre-existing unmanaged passthrough DaemonSet is preserved untouched and reports AlreadyPresent", func(t *testing.T) {
		customImage := "custom.registry/nvidia-plugin:v0.15.0"
		existingDS := &appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      manifests.PassthroughDaemonSetName,
				Namespace: manifests.DefaultPluginNamespace,
			},
			Spec: appsv1.DaemonSetSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{
							{Name: "nvidia-device-plugin-ctr", Image: customImage},
						},
					},
				},
			},
			Status: appsv1.DaemonSetStatus{
				DesiredNumberScheduled: 3,
				NumberReady:            3,
			},
		}
		client := fake.NewSimpleClientset(existingDS)
		b := New(client, Config{ClusterID: "gpu-cluster-1", Enabled: true})

		res, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Status.Phase != api.PassthroughPhaseAlreadyPresent || res.Status.ManagedByMaas || res.Status.Image != customImage {
			t.Fatalf("unexpected AlreadyPresent status: %+v", res.Status)
		}
	})

	t.Run("0-Pod external NVIDIA DaemonSet in another namespace causes Skipped (ExternalPluginDetected)", func(t *testing.T) {
		hostPathDir := corev1.HostPathDirectory
		extDS := &appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "nvidia-device-plugin-daemonset",
				Namespace: "gpu-operator",
				Labels:    map[string]string{"app": "nvidia-device-plugin-daemonset"},
			},
			Spec: appsv1.DaemonSetSpec{
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{"app": "nvidia-device-plugin-daemonset"},
					},
					Spec: corev1.PodSpec{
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
				},
			},
			Status: appsv1.DaemonSetStatus{DesiredNumberScheduled: 0, NumberReady: 0},
		}
		client := fake.NewSimpleClientset(extDS)
		b := New(client, Config{ClusterID: "gpu-cluster-1", Enabled: true})

		res, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Status.Phase != api.PassthroughPhaseSkipped || res.Status.Reason != api.ReasonExternalPluginDetected {
			t.Fatalf("expected Skipped ExternalPluginDetected for 0-Pod external DS, got %+v", res.Status)
		}
	})

	t.Run("unrelated pod with matching label but no kubelet device-plugins mount does NOT block install", func(t *testing.T) {
		unrelatedPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "unrelated-app-0",
				Namespace: "default",
				Labels:    map[string]string{"app": "nvidia-device-plugin"},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "web", Image: "nginx:latest"}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		client := fake.NewSimpleClientset(unrelatedPod)
		attachReadyOnCreateReactor(client, 1)

		b := New(client, Config{ClusterID: "gpu-cluster-1", Enabled: true})
		res, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Status.Phase != api.PassthroughPhaseReady {
			t.Fatalf("unrelated pod without device-plugins mount must not trigger ExternalPluginDetected; got %+v", res.Status)
		}
	})

	t.Run("pure vGPU cluster with volcano-device-plugin skips default passthrough install", func(t *testing.T) {
		volcanoDS := manifests.BuildVolcanoDaemonSet(manifests.DefaultPluginNamespace, "")
		vgpuNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "gpu-node-1",
				Labels: map[string]string{api.NodeGPUModeLabel: string(api.GPUModeVGPU)},
			},
		}
		client := fake.NewSimpleClientset(volcanoDS, vgpuNode)
		b := New(client, Config{ClusterID: "gpu-cluster-1", Enabled: true})

		res, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Status.Phase != api.PassthroughPhaseSkipped || res.Status.Reason != api.ReasonVGPUOnlyCluster {
			t.Fatalf("expected Skipped VGPUOnlyCluster, got %+v", res.Status)
		}
	})

	t.Run("mixed cluster with volcano DS + labeled vGPU node + unlabeled NVIDIA node installs passthrough DS", func(t *testing.T) {
		volcanoDS := manifests.BuildVolcanoDaemonSet(manifests.DefaultPluginNamespace, "")
		vgpuNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "gpu-node-vgpu",
				Labels: map[string]string{api.NodeGPUModeLabel: string(api.GPUModeVGPU)},
			},
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{checker.ResourceVolcanoVGPUNum: resource.MustParse("10")},
			},
		}
		bareNvidiaNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "gpu-node-bare",
				Labels: map[string]string{checker.LabelNvidiaGPUPresent: "true"},
			},
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{checker.ResourceNvidiaGPU: resource.MustParse("2")},
			},
		}
		client := fake.NewSimpleClientset(volcanoDS, vgpuNode, bareNvidiaNode)
		attachReadyOnCreateReactor(client, 1)

		b := New(client, Config{ClusterID: "gpu-cluster-1", Enabled: true})
		res, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Status.Phase != api.PassthroughPhaseReady {
			t.Fatalf("mixed cluster with unlabeled NVIDIA node should install passthrough DS, got %+v", res.Status)
		}
	})

	t.Run("cluster with unlabeled vGPU node (external Volcano) skips passthrough install to prevent conflict", func(t *testing.T) {
		unlabeledVGPUNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "ext-vgpu-node",
				Labels: map[string]string{checker.LabelNvidiaGPUPresent: "true"},
			},
			Status: corev1.NodeStatus{
				Capacity:    corev1.ResourceList{checker.ResourceVolcanoVGPUNum: resource.MustParse("10")},
				Allocatable: corev1.ResourceList{checker.ResourceVolcanoVGPUNum: resource.MustParse("10")},
			},
		}
		client := fake.NewSimpleClientset(unlabeledVGPUNode)
		b := New(client, Config{ClusterID: "gpu-cluster-1", Enabled: true})

		res, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Status.Phase != api.PassthroughPhaseSkipped || res.Status.Reason != api.ReasonVGPUOnlyCluster {
			t.Fatalf("expected Skipped VGPUOnlyCluster when unlabeled vGPU node exists, got %+v", res.Status)
		}
	})

	t.Run("second Bootstrapper instance after manager restart respects persisted delete-daemonset intent before Volcano exists", func(t *testing.T) {
		stateCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      manifests.PassthroughStateConfigMapName,
				Namespace: manifests.DefaultPluginNamespace,
			},
			Data: map[string]string{
				manifests.StateKeyPassthroughDeleted: "true",
			},
		}
		// Neither passthrough DS nor volcano DS exists yet (exact restart window during delete-daemonset).
		client := fake.NewSimpleClientset(stateCM)
		restartedBootstrapper := New(client, Config{ClusterID: "gpu-cluster-1", Enabled: true})

		res, err := restartedBootstrapper.Reconcile(ctx)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Status.Phase != api.PassthroughPhaseSkipped || res.Status.Reason != api.ReasonVGPUOnlyCluster {
			t.Fatalf("expected Skipped after persisted delete-daemonset intent, got %+v", res.Status)
		}
		if _, err := client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.PassthroughDaemonSetName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("restarted bootstrapper must NOT recreate passthrough DS after persisted delete-daemonset")
		}
	})

	t.Run("returns error and Failed status on transient API failure", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		client.PrependReactor("get", "daemonsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("apiserver unavailable")
		})
		b := New(client, Config{ClusterID: "gpu-cluster-1", Enabled: true})

		res, err := b.Reconcile(ctx)
		if err == nil {
			t.Fatalf("expected error on API failure")
		}
		if res.Status.Phase != api.PassthroughPhaseFailed || res.Status.Reason != api.ReasonBootstrapError {
			t.Fatalf("expected Failed/InstallError status, got %+v", res.Status)
		}
	})
}
