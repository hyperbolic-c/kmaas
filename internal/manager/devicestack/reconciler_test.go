package devicestack

import (
	"context"
	"testing"
	"time"

	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/apis/maas/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
)

func newFakeDynamicClient() *dynamicfake.FakeDynamicClient {
	scheme := runtime.NewScheme()
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		v1alpha1.DeviceStackStateGVR: "DeviceStackStateList",
	})
}

func TestReconcilerAllSevenProfilesAndCRDStateLifecycle(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		nodeName    string
		arch        api.CPUArch
		vendor      api.AcceleratorVendor
		wantProfile string
		wantDS      string
		podLabelKey string
		podLabelVal string
	}{
		{"node-x86-nv", api.CPUArchX86, api.VendorNVIDIA, "x86-nvidia", manifests.PassthroughDaemonSetName, manifests.PassthroughPodLabelKey, manifests.PassthroughPodLabelValue},
		{"node-arm-asc", api.CPUArchARM, api.VendorAscend, "arm-ascend", "ascend-device-plugin-daemonset", "app.kubernetes.io/name", "ascend-device-plugin-daemonset"},
		{"node-arm-ilu", api.CPUArchARM, api.VendorIluvatar, "arm-iluvatar", "iluvatar-device-plugin-arm", "app.kubernetes.io/name", "iluvatar-device-plugin-arm"},
		{"node-c86-hyg", api.CPUArchC86, api.VendorHygon, "c86-hygon", "hygon-dcu-device-plugin", "app.kubernetes.io/name", "hygon-dcu-device-plugin"},
		{"node-c86-klx", api.CPUArchC86, api.VendorKunlunxin, "c86-kunlunxin", "kunlunxin-device-plugin", "app.kubernetes.io/name", "kunlunxin-device-plugin"},
		{"node-c86-ilu", api.CPUArchC86, api.VendorIluvatar, "c86-iluvatar", "iluvatar-device-plugin-c86", "app.kubernetes.io/name", "iluvatar-device-plugin-c86"},
		{"node-c86-mtx", api.CPUArchC86, api.VendorMetaX, "c86-metax", "metax-device-plugin", "app.kubernetes.io/name", "metax-device-plugin"},
	}

	var objs []runtime.Object
	for _, tc := range cases {
		objs = append(objs, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: tc.nodeName}})
	}
	kube := fake.NewSimpleClientset(objs...)
	dyn := newFakeDynamicClient()
	stateClient := NewDynamicStateClient(dyn, v1alpha1.DefaultCRDNamespace)

	rec := NewReconciler(kube, stateClient, Config{
		ClusterID:       "hetero-cluster",
		RequeueInterval: 20 * time.Millisecond,
	})

	for _, tc := range cases {
		report := api.NodeHardwareReport{
			NodeName: tc.nodeName,
			Arch:     tc.arch,
			Devices:  []api.AcceleratorDevice{{Vendor: tc.vendor, Count: 4}},
		}

		// Pass 1: installs DS, labels node, writes Reconciling to DeviceStackState CRD.
		res1, err := rec.ReconcileNode(ctx, report)
		if err != nil {
			t.Fatalf("%s pass 1 error: %v", tc.nodeName, err)
		}
		if res1.State.Status.Phase != v1alpha1.DeviceStackPhaseReconciling || res1.RequeueAfter == 0 {
			t.Fatalf("%s expected Reconciling with requeue, got %+v", tc.nodeName, res1.State.Status)
		}

		// Verify node labels & DaemonSet created.
		n, _ := kube.CoreV1().Nodes().Get(ctx, tc.nodeName, metav1.GetOptions{})
		if n.Labels[api.NodeArchLabel] != string(tc.arch) || n.Labels[api.ProfileLabelKey(tc.wantProfile)] != "true" {
			t.Fatalf("%s unexpected node labels: %+v", tc.nodeName, n.Labels)
		}
		ds, err := kube.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, tc.wantDS, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("%s expected DS %q created: %v", tc.nodeName, tc.wantDS, err)
		}

		// Simulate Pod becoming Ready on this node.
		_, err = kube.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      tc.wantDS + "-" + tc.nodeName,
				Namespace: manifests.DefaultPluginNamespace,
				Labels:    map[string]string{tc.podLabelKey: tc.podLabelVal},
			},
			Spec: corev1.PodSpec{
				NodeName:   tc.nodeName,
				Containers: []corev1.Container{{Name: "plugin", Image: ds.Spec.Template.Spec.Containers[0].Image}},
			},
			Status: corev1.PodStatus{
				Phase:      corev1.PodRunning,
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("%s create ready pod: %v", tc.nodeName, err)
		}

		// Pass 2: converges to Ready in DeviceStackState CRD.
		res2, err := rec.ReconcileNode(ctx, report)
		if err != nil {
			t.Fatalf("%s pass 2 error: %v", tc.nodeName, err)
		}
		if res2.State.Status.Phase != v1alpha1.DeviceStackPhaseReady || res2.RequeueAfter != 0 {
			t.Fatalf("%s expected Ready, got %+v", tc.nodeName, res2.State.Status)
		}

		// Verify persisted CRD state via StateClient.Get.
		persisted, err := stateClient.Get(ctx, tc.nodeName)
		if err != nil {
			t.Fatalf("%s get CRD failed: %v", tc.nodeName, err)
		}
		if persisted.Status.ProfilesSummary != tc.wantProfile || persisted.Status.ComponentsSummary != "1/1" {
			t.Fatalf("%s unexpected persisted CRD status: %+v", tc.nodeName, persisted.Status)
		}
	}

	// Verify all 7 CRD objects exist when listed.
	all, err := stateClient.List(ctx)
	if err != nil || len(all) != 7 {
		t.Fatalf("expected 7 DeviceStackState CRD objects, got len=%d err=%v", len(all), err)
	}
}

func TestReconcilerNoAcceleratorUnsupportedAndVGPUSkip(t *testing.T) {
	ctx := context.Background()
	kube := fake.NewSimpleClientset(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "cpu-node"}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "arm-hygon-unsupported"}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{
			Name:   "vgpu-nvidia-node",
			Labels: map[string]string{api.NodeGPUModeLabel: string(api.GPUModeVGPU)},
		}},
	)
	stateClient := NewDynamicStateClient(newFakeDynamicClient(), v1alpha1.DefaultCRDNamespace)
	rec := NewReconciler(kube, stateClient, Config{ClusterID: "c1"})

	// 1. CPU-only node -> Ready 0/0.
	resCPU, err := rec.ReconcileNode(ctx, api.NodeHardwareReport{NodeName: "cpu-node", Arch: api.CPUArchX86})
	if err != nil || resCPU.State.Status.Phase != v1alpha1.DeviceStackPhaseReady || resCPU.State.Status.ComponentsSummary != "0/0" {
		t.Fatalf("unexpected CPU-only state: res=%+v err=%v", resCPU.State, err)
	}

	// 2. Unsupported arch+vendor combo -> Unsupported.
	resUnsup, err := rec.ReconcileNode(ctx, api.NodeHardwareReport{
		NodeName: "arm-hygon-unsupported",
		Arch:     api.CPUArchARM,
		Devices:  []api.AcceleratorDevice{{Vendor: api.VendorHygon, Count: 1}},
	})
	if err != nil || resUnsup.State.Status.Phase != v1alpha1.DeviceStackPhaseUnsupported {
		t.Fatalf("expected Unsupported phase, got res=%+v err=%v", resUnsup.State, err)
	}

	// 3. NVIDIA node already in vGPU mode -> passthrough component skipped cleanly, Ready.
	resVGPU, err := rec.ReconcileNode(ctx, api.NodeHardwareReport{
		NodeName: "vgpu-nvidia-node",
		Arch:     api.CPUArchX86,
		Devices:  []api.AcceleratorDevice{{Vendor: api.VendorNVIDIA, Count: 2}},
	})
	if err != nil || resVGPU.State.Status.Phase != v1alpha1.DeviceStackPhaseReady || len(resVGPU.State.Status.Components) != 1 || resVGPU.State.Status.Components[0].Phase != v1alpha1.ComponentPhaseSkipped {
		t.Fatalf("expected Skipped passthrough on vGPU node, got res=%+v err=%v", resVGPU.State, err)
	}
}
