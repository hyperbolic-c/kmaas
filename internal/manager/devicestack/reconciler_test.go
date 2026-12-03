package devicestack

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/apis/maas/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/yaml"
)

func newFakeDynamicClient() *dynamicfake.FakeDynamicClient {
	scheme := runtime.NewScheme()
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		v1alpha1.DeviceStackStateGVR: "DeviceStackStateList",
	})
}

func attachDSUIDReactor(kube *fake.Clientset) {
	kube.PrependReactor("create", "daemonsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca := action.(k8stesting.CreateAction)
		ds := ca.GetObject().(*appsv1.DaemonSet).DeepCopy()
		if ds.UID == "" {
			ds.UID = types.UID("uid-" + ds.Name)
		}
		if err := kube.Tracker().Add(ds); err != nil {
			return true, nil, err
		}
		return true, ds, nil
	})
}

func makeOwnedReadyPod(ds *appsv1.DaemonSet, nodeName string) *corev1.Pod {
	isCtrl := true
	podLabels := make(map[string]string, len(ds.Spec.Template.Labels))
	for k, v := range ds.Spec.Template.Labels {
		podLabels[k] = v
	}
	ann := make(map[string]string, len(ds.Spec.Template.Annotations))
	for k, v := range ds.Spec.Template.Annotations {
		ann[k] = v
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        ds.Name + "-" + nodeName,
			Namespace:   ds.Namespace,
			Labels:      podLabels,
			Annotations: ann,
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "apps/v1",
					Kind:       "DaemonSet",
					Name:       ds.Name,
					UID:        ds.UID,
					Controller: &isCtrl,
				},
			},
		},
		Spec: corev1.PodSpec{
			NodeName:   nodeName,
			Containers: []corev1.Container{{Name: "plugin", Image: ds.Spec.Template.Spec.Containers[0].Image}},
		},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}

func TestReconcilerAllSevenProfilesAndKunlunxinBeforeNvidiaOrder(t *testing.T) {
	ctx := context.Background()

	// H3: Deliberately put c86-kunlunxin BEFORE x86-nvidia to prove Kunlunxin's k8s-device-plugin
	// image is never misclassified as an external NVIDIA plugin!
	cases := []struct {
		nodeName    string
		arch        api.CPUArch
		vendor      api.AcceleratorVendor
		wantProfile string
		wantDS      string
		isNvidia    bool
	}{
		{"node-c86-klx", api.CPUArchC86, api.VendorKunlunxin, "c86-kunlunxin", "kunlunxin-device-plugin", false},
		{"node-x86-nv", api.CPUArchX86, api.VendorNVIDIA, "x86-nvidia", manifests.PassthroughDaemonSetName, true},
		{"node-arm-asc", api.CPUArchARM, api.VendorAscend, "arm-ascend", "ascend-device-plugin-daemonset", false},
		{"node-arm-ilu", api.CPUArchARM, api.VendorIluvatar, "arm-iluvatar", "iluvatar-device-plugin-arm", false},
		{"node-c86-hyg", api.CPUArchC86, api.VendorHygon, "c86-hygon", "hygon-dcu-device-plugin", false},
		{"node-c86-ilu", api.CPUArchC86, api.VendorIluvatar, "c86-iluvatar", "iluvatar-device-plugin-c86", false},
		{"node-c86-mtx", api.CPUArchC86, api.VendorMetaX, "c86-metax", "metax-device-plugin", false},
	}

	var objs []runtime.Object
	for _, tc := range cases {
		objs = append(objs, &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: tc.nodeName, UID: types.UID("node-uid-" + tc.nodeName)},
			Status:     corev1.NodeStatus{Allocatable: corev1.ResourceList{}},
		})
	}
	kube := fake.NewSimpleClientset(objs...)
	attachDSUIDReactor(kube)
	stateClient := NewDynamicStateClient(newFakeDynamicClient(), v1alpha1.DefaultCRDNamespace)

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

		ds, err := kube.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, tc.wantDS, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("%s expected DS %q created: %v", tc.nodeName, tc.wantDS, err)
		}

		// H7: Verify Ascend ClusterRole + ClusterRoleBinding were created.
		if tc.vendor == api.VendorAscend {
			if _, err := kube.RbacV1().ClusterRoles().Get(ctx, "ascend-device-plugin-daemonset", metav1.GetOptions{}); err != nil {
				t.Fatalf("expected Ascend ClusterRole created: %v", err)
			}
			if _, err := kube.RbacV1().ClusterRoleBindings().Get(ctx, "ascend-device-plugin-daemonset", metav1.GetOptions{}); err != nil {
				t.Fatalf("expected Ascend ClusterRoleBinding created: %v", err)
			}
		}

		// M2: Create a Pod WITHOUT valid owner UID -> must NOT satisfy Ready!
		fakeUnowned := makeOwnedReadyPod(ds, tc.nodeName)
		fakeUnowned.Name = "unowned-" + tc.nodeName
		fakeUnowned.OwnerReferences = nil
		_, _ = kube.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, fakeUnowned, metav1.CreateOptions{})
		resUnowned, err := rec.ReconcileNode(ctx, report)
		if err != nil || resUnowned.State.Status.Phase != v1alpha1.DeviceStackPhaseReconciling {
			t.Fatalf("%s unowned pod must not mark component Ready, got %+v err=%v", tc.nodeName, resUnowned.State.Status, err)
		}

		// Create real DS-owned Ready pod.
		_, err = kube.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, makeOwnedReadyPod(ds, tc.nodeName), metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("%s create ready pod: %v", tc.nodeName, err)
		}

		// M2: For NVIDIA, pod Ready while nvidia.com/gpu=0 must stay Reconciling (WaitingForGPUResources)!
		if tc.isNvidia {
			resNoGPU, err := rec.ReconcileNode(ctx, report)
			if err != nil || resNoGPU.State.Status.Phase != v1alpha1.DeviceStackPhaseReconciling ||
				resNoGPU.State.Status.Components[0].Reason != api.ReasonWaitingForGPUResources {
				t.Fatalf("expected WaitingForGPUResources when nvidia.com/gpu=0, got %+v err=%v", resNoGPU.State.Status, err)
			}
			n, _ := kube.CoreV1().Nodes().Get(ctx, tc.nodeName, metav1.GetOptions{})
			n.Status.Allocatable[checker.ResourceNvidiaGPU] = resource.MustParse("4")
			_, _ = kube.CoreV1().Nodes().UpdateStatus(ctx, n, metav1.UpdateOptions{})
		}

		// Pass 2: converges to Ready in DeviceStackState CRD with Node OwnerReference.
		res2, err := rec.ReconcileNode(ctx, report)
		if err != nil {
			t.Fatalf("%s pass 2 error: %v", tc.nodeName, err)
		}
		if res2.State.Status.Phase != v1alpha1.DeviceStackPhaseReady || res2.RequeueAfter != 0 {
			t.Fatalf("%s expected Ready, got %+v", tc.nodeName, res2.State.Status)
		}
		if len(res2.State.OwnerReferences) != 1 || res2.State.OwnerReferences[0].Kind != "Node" {
			t.Fatalf("%s expected Node OwnerReference on DeviceStackState, got %+v", tc.nodeName, res2.State.OwnerReferences)
		}
	}
}

func TestH1CanonicalNvidiaDSPreservedWithoutNarrowing(t *testing.T) {
	ctx := context.Background()
	failTrue := true
	// Existing canonical DS created by bootstrap with admin's custom selector & FAIL_ON_INIT_ERROR=true.
	existingDS := manifests.BuildPassthroughDaemonSet(manifests.PassthroughOptions{
		NodeSelector:    map[string]string{"gpu-tier": "prod"},
		FailOnInitError: &failTrue,
	})
	existingDS.UID = types.UID("uid-existing-nv")

	node1 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "nv-node-1", UID: types.UID("u1"), Labels: map[string]string{"gpu-tier": "prod"}},
		Status:     corev1.NodeStatus{Allocatable: corev1.ResourceList{checker.ResourceNvidiaGPU: resource.MustParse("2")}},
	}
	node2 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "nv-node-2-unreported", UID: types.UID("u2"), Labels: map[string]string{"gpu-tier": "prod"}},
	}

	kube := fake.NewSimpleClientset(existingDS, node1, node2, makeOwnedReadyPod(existingDS, "nv-node-1"))
	stateClient := NewDynamicStateClient(newFakeDynamicClient(), v1alpha1.DefaultCRDNamespace)
	rec := NewReconciler(kube, stateClient, Config{ClusterID: "c1"})

	// Only node1 reports x86-nvidia.
	res, err := rec.ReconcileNode(ctx, api.NodeHardwareReport{
		NodeName: "nv-node-1",
		Arch:     api.CPUArchX86,
		Devices:  []api.AcceleratorDevice{{Vendor: api.VendorNVIDIA, Count: 2}},
	})
	if err != nil || res.State.Status.Phase != v1alpha1.DeviceStackPhaseReady {
		t.Fatalf("expected Ready observing existing DS, got res=%+v err=%v", res.State, err)
	}

	// Verify existing DS NodeSelector & FAIL_ON_INIT_ERROR=true were NEVER overwritten (H1).
	dsAfter, _ := kube.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.PassthroughDaemonSetName, metav1.GetOptions{})
	if len(dsAfter.Spec.Template.Spec.NodeSelector) != 1 || dsAfter.Spec.Template.Spec.NodeSelector["gpu-tier"] != "prod" {
		t.Fatalf("canonical nvidia DS NodeSelector must NOT be narrowed/overwritten, got %+v", dsAfter.Spec.Template.Spec.NodeSelector)
	}
	if dsAfter.Spec.Template.Spec.Containers[0].Env[0].Value != "true" {
		t.Fatalf("canonical nvidia DS FAIL_ON_INIT_ERROR=true must be preserved")
	}
}

func TestH2OptOutH8OrphanGCM5DeletedNodeM7InvalidConfigFallbackAndL2Conditions(t *testing.T) {
	ctx := context.Background()
	allowFalse := false
	baseTime := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	now := baseTime

	nodeNV := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "nv-optout", UID: types.UID("uid-nv")}}
	nodeHygon := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "hygon-node", UID: types.UID("uid-hyg")}}
	unmanagedExternalDS := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Name: "user-custom-plugin", Namespace: manifests.DefaultPluginNamespace},
	}

	kube := fake.NewSimpleClientset(nodeNV, nodeHygon, unmanagedExternalDS)
	attachDSUIDReactor(kube)
	stateClient := NewDynamicStateClient(newFakeDynamicClient(), v1alpha1.DefaultCRDNamespace)
	rec := NewReconciler(kube, stateClient, Config{
		ClusterID:                     "c1",
		AllowNvidiaPassthroughInstall: &allowFalse,
		Clock:                         func() time.Time { return now },
	})

	// H2: AllowNvidiaPassthroughInstall=false must skip installing nvidia-device-plugin-daemonset.
	resNV, err := rec.ReconcileNode(ctx, api.NodeHardwareReport{
		NodeName: "nv-optout",
		Arch:     api.CPUArchX86,
		Devices:  []api.AcceleratorDevice{{Vendor: api.VendorNVIDIA, Count: 2}},
	})
	if err != nil || len(resNV.State.Status.Components) != 1 || resNV.State.Status.Components[0].Reason != api.ReasonBootstrapDisabled {
		t.Fatalf("expected Disabled skip for NVIDIA when opt-out, got res=%+v err=%v", resNV.State, err)
	}
	if _, err := kube.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.PassthroughDaemonSetName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("must not create nvidia DS when AllowNvidiaPassthroughInstall=false")
	}

	// Reconcile hygon-node -> creates hygon-dcu-device-plugin.
	hyReport := api.NodeHardwareReport{
		NodeName: "hygon-node",
		Arch:     api.CPUArchC86,
		Devices:  []api.AcceleratorDevice{{Vendor: api.VendorHygon, Count: 4}},
	}
	resH1, err := rec.ReconcileNode(ctx, hyReport)
	if err != nil {
		t.Fatalf("hygon pass 1 error: %v", err)
	}
	condTime1 := resH1.State.Status.Conditions[0].LastTransitionTime

	// L2: Advance clock and reconcile unchanged state -> LastTransitionTime must NOT reset!
	now = baseTime.Add(5 * time.Minute)
	resH2, err := rec.ReconcileNode(ctx, hyReport)
	if err != nil {
		t.Fatalf("hygon pass 2 error: %v", err)
	}
	if !resH2.State.Status.Conditions[0].LastTransitionTime.Equal(&condTime1) {
		t.Fatalf("expected unchanged condition LastTransitionTime preserved: got %v want %v", resH2.State.Status.Conditions[0].LastTransitionTime, condTime1)
	}

	// M7: Write invalid YAML into maas-device-stack-config -> must fall back to last-known-good config with ConfigValid=False!
	cm, _ := kube.CoreV1().ConfigMaps(DefaultConfigMapNamespace).Get(ctx, DefaultConfigMapName, metav1.GetOptions{})
	origYAML := cm.Data[ConfigDataKey]
	cm.Data[ConfigDataKey] = "not: [valid: yaml"
	_, _ = kube.CoreV1().ConfigMaps(DefaultConfigMapNamespace).Update(ctx, cm, metav1.UpdateOptions{})

	resFallback, err := rec.ReconcileNode(ctx, hyReport)
	if err != nil {
		t.Fatalf("expected fallback to last-known-good config instead of error, got %v", err)
	}
	foundInvalidCond := false
	for _, c := range resFallback.State.Status.Conditions {
		if c.Type == "ConfigValid" && c.Status == metav1.ConditionFalse {
			foundInvalidCond = true
		}
	}
	if !foundInvalidCond {
		t.Fatalf("expected ConfigValid=False condition during invalid config fallback, got %+v", resFallback.State.Status.Conditions)
	}

	// H8: Restore valid config with hygon component disabled -> managed hygon DS must be garbage-collected,
	// while unmanaged external DS remains untouched!
	var updatedCfg DeviceStackConfig
	if err := yaml.Unmarshal([]byte(origYAML), &updatedCfg); err != nil {
		t.Fatalf("parse origYAML: %v", err)
	}
	disabled := false
	for i := range updatedCfg.Profiles {
		if updatedCfg.Profiles[i].Name == "c86-hygon" {
			updatedCfg.Profiles[i].Components[0].Enabled = &disabled
		}
	}
	updatedYAML, err := yaml.Marshal(updatedCfg)
	if err != nil {
		t.Fatalf("marshal updatedCfg: %v", err)
	}
	cm.Data[ConfigDataKey] = string(updatedYAML)
	_, _ = kube.CoreV1().ConfigMaps(DefaultConfigMapNamespace).Update(ctx, cm, metav1.UpdateOptions{})

	if _, err := rec.ReconcileNode(ctx, hyReport); err != nil {
		t.Fatalf("reconcile after disabling hygon component: %v", err)
	}
	if _, err := kube.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, "hygon-dcu-device-plugin", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected disabled managed hygon DS to be garbage-collected")
	}
	if _, err := kube.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, "user-custom-plugin", metav1.GetOptions{}); err != nil {
		t.Fatalf("unmanaged external DS must never be deleted by orphan GC: %v", err)
	}

	// M5: Delete node -> ReconcileNode returns ErrNodeDeleted and removes stale DeviceStackState CRD!
	_ = kube.CoreV1().Nodes().Delete(ctx, "hygon-node", metav1.DeleteOptions{})
	if _, err := rec.ReconcileNode(ctx, hyReport); !errors.Is(err, ErrNodeDeleted) {
		t.Fatalf("expected ErrNodeDeleted for deleted node, got %v", err)
	}
	if _, err := stateClient.Get(ctx, "hygon-node"); !apierrors.IsNotFound(err) {
		t.Fatalf("expected DeviceStackState CRD deleted when node is gone, got err=%v", err)
	}
}

func TestControllerRestartHydrationAndStaleReportOrdering(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "c86-restart-node", UID: types.UID("uid-restart-1")}}
	kube := fake.NewSimpleClientset(node)
	attachDSUIDReactor(kube)
	stateClient := NewDynamicStateClient(newFakeDynamicClient(), v1alpha1.DefaultCRDNamespace)

	// Pre-seed an existing DeviceStackState CRD from before manager restart (M4).
	t1 := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	_, err := stateClient.Upsert(ctx, &v1alpha1.DeviceStackState{
		ObjectMeta: metav1.ObjectMeta{Name: "c86-restart-node", Namespace: v1alpha1.DefaultCRDNamespace},
		Spec:       v1alpha1.DeviceStackStateSpec{NodeName: "c86-restart-node", DesiredProfiles: []string{"c86-hygon"}},
		Status: v1alpha1.DeviceStackStateStatus{
			Phase: v1alpha1.DeviceStackPhaseReady,
			Hardware: &api.NodeHardwareReport{
				NodeName:   "c86-restart-node",
				NodeUID:    "uid-restart-1",
				ReportSeq:  5,
				Arch:       api.CPUArchC86,
				Devices:    []api.AcceleratorDevice{{Vendor: api.VendorHygon, Count: 2}},
				ReportedAt: t1,
			},
		},
	})
	if err != nil {
		t.Fatalf("seed CRD failed: %v", err)
	}

	rec := NewReconciler(kube, stateClient, Config{ClusterID: "c1", RequeueInterval: 20 * time.Millisecond})
	ctrl := NewController(kube, rec)
	go ctrl.Run(ctx)
	defer func() {
		cancel()
		ctrl.Wait()
	}()

	// M4: Restarted controller must hydrate c86-restart-node and automatically ensure hygon-dcu-device-plugin DS!
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := kube.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, "hygon-dcu-device-plugin", metav1.GetOptions{}); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := kube.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, "hygon-dcu-device-plugin", metav1.GetOptions{}); err != nil {
		t.Fatalf("expected hydrated node to reconcile hygon DS after restart: %v", err)
	}

	// M5: Older ReportSeq (3 < 5) for same NodeUID must be ignored.
	if err := ctrl.RecordHardwareReport(api.NodeHardwareReport{
		NodeName:   "c86-restart-node",
		NodeUID:    "uid-restart-1",
		ReportSeq:  3,
		Arch:       api.CPUArchC86,
		Devices:    nil, // stale empty report must NOT overwrite sequence 5!
		ReportedAt: t1.Add(time.Minute),
	}); err != nil {
		t.Fatalf("RecordHardwareReport error: %v", err)
	}
	ctrl.mu.RLock()
	curRep := ctrl.reports["c86-restart-node"]
	ctrl.mu.RUnlock()
	if curRep.ReportSeq != 5 || len(curRep.Devices) != 1 {
		t.Fatalf("stale lower ReportSeq must not overwrite fresher report: got %+v", curRep)
	}
}
