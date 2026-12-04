package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/deviceplugin"
	"github.com/sangfor/maas/pkg/deviceplugin/adapter/memstore"
	dpcontroller "github.com/sangfor/maas/pkg/deviceplugin/controller"
	dpmanager "github.com/sangfor/maas/pkg/deviceplugin/manager"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
)

// ascendVNPUDriver demonstrates how cleanly a new accelerator mode transition
// (Huawei Ascend NPU passthrough -> vNPU) plugs into ManagerModule using ONLY
// public pkg/deviceplugin/manager APIs (zero internal/ imports, zero changes to
// Controller/PG/SwitchEngine/Cordon/Hydration).
type ascendVNPUDriver struct {
	client    kubernetes.Interface
	namespace string
	occupancy dpmanager.OccupancyChecker
}

var _ dpmanager.ModeSwitchDriver = (*ascendVNPUDriver)(nil)

const (
	ascendPassthroughDSName = "ascend-device-plugin-daemonset"
	ascendVNPUDSName        = "ascend-vnpu-device-plugin"
	resourceAscend910       = corev1.ResourceName("huawei.com/Ascend910")
	resourceAscendNPUCore   = corev1.ResourceName("huawei.com/npu-core")
)

type ascendVNPUConfig struct {
	Template string `json:"template"`
}

func newAscendVNPUDriver(client kubernetes.Interface, namespace string) *ascendVNPUDriver {
	return &ascendVNPUDriver{
		client:    client,
		namespace: namespace,
		occupancy: dpmanager.NewResourceOccupancyChecker(client, dpmanager.ResourceOccupancyConfig{
			PluginNamespace:  namespace,
			ResourceNames:    []corev1.ResourceName{resourceAscend910, resourceAscendNPUCore},
			ResourcePrefixes: []string{"huawei.com/Ascend"},
			ExemptPodLabels: map[string][]string{
				"app.kubernetes.io/name": {ascendPassthroughDSName, ascendVNPUDSName},
			},
		}),
	}
}

func (d *ascendVNPUDriver) Name() string                  { return "ascend-vnpu" }
func (d *ascendVNPUDriver) Vendor() api.AcceleratorVendor { return api.VendorAscend }
func (d *ascendVNPUDriver) ModeLabelKey() string          { return api.NodeDeviceModeLabel(api.VendorAscend) }
func (d *ascendVNPUDriver) DeviceInUseReason() string     { return api.ReasonDeviceInUse }

func (d *ascendVNPUDriver) Supports(_ api.GPUMode, toMode api.GPUMode) bool {
	return toMode == api.GPUModeVNPU
}

func (d *ascendVNPUDriver) ValidateRequest(req api.SwitchRequest) error {
	if len(req.ModeConfig) == 0 {
		return nil
	}
	var cfg ascendVNPUConfig
	if err := json.Unmarshal(req.ModeConfig, &cfg); err != nil {
		return fmt.Errorf("invalid ascend vNPU modeConfig: %w", err)
	}
	if strings.TrimSpace(cfg.Template) == "" {
		return errors.New("ascend vNPU modeConfig.template must not be empty")
	}
	return nil
}

func (d *ascendVNPUDriver) CurrentMode(node *corev1.Node) api.GPUMode {
	if node == nil {
		return ""
	}
	if m := api.GPUMode(node.Labels[d.ModeLabelKey()]); m != "" {
		return m
	}
	if q, ok := node.Status.Allocatable[resourceAscendNPUCore]; ok && q.Cmp(resource.MustParse("0")) > 0 {
		return api.GPUModeVNPU
	}
	if q, ok := node.Status.Allocatable[resourceAscend910]; ok && q.Cmp(resource.MustParse("0")) > 0 {
		return api.GPUModePassthrough
	}
	return ""
}

func (d *ascendVNPUDriver) DetectHardware(_ context.Context, node *corev1.Node) (bool, string, string) {
	if node.Labels[api.NodeAcceleratorLabel] == string(api.VendorAscend) {
		return true, "", "matched maas accelerator=ascend label"
	}
	if q, ok := node.Status.Allocatable[resourceAscend910]; ok && q.Cmp(resource.MustParse("0")) > 0 {
		return true, "", "matched huawei.com/Ascend910 capacity"
	}
	return false, api.ReasonHardwareMismatch, fmt.Sprintf("node %q has no Huawei Ascend NPU", node.Name)
}

func (d *ascendVNPUDriver) CheckExternalConflict(context.Context, *corev1.Node, api.SwitchRequest) (string, error) {
	return "", nil
}

func (d *ascendVNPUDriver) ValidateClusterGuards(context.Context, *corev1.Node, api.SwitchRequest) (string, string, error) {
	return "", "", nil
}

func (d *ascendVNPUDriver) FindOccupyingPods(ctx context.Context, nodeName string) ([]string, error) {
	return d.occupancy.FindOccupyingPods(ctx, nodeName)
}

func (d *ascendVNPUDriver) DeactivateSource(ctx context.Context, _ *corev1.Node, _ api.SwitchRequest) error {
	ds, err := d.client.AppsV1().DaemonSets(d.namespace).Get(ctx, ascendPassthroughDSName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	upd := ds.DeepCopy()
	if dpmanager.EnsureExcludeDeviceModesAffinity(upd, d.ModeLabelKey(), []string{string(api.GPUModeSwitching), string(api.GPUModeVNPU)}) {
		_, err = d.client.AppsV1().DaemonSets(d.namespace).Update(ctx, upd, metav1.UpdateOptions{})
		return err
	}
	return nil
}

func (d *ascendVNPUDriver) IsSourceActiveOnNode(ctx context.Context, nodeName string) (bool, string, error) {
	pods, err := d.client.CoreV1().Pods(d.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: labels.SelectorFromSet(labels.Set{"app.kubernetes.io/name": ascendPassthroughDSName}).String(),
	})
	if err != nil {
		return false, "", err
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Spec.NodeName == nodeName && p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed {
			return true, fmt.Sprintf("waiting for %s pod %s on node %q to exit", ascendPassthroughDSName, p.Name, nodeName), nil
		}
	}
	return false, "", nil
}

func (d *ascendVNPUDriver) ActivateTarget(ctx context.Context, _ *corev1.Node, req api.SwitchRequest) error {
	if _, err := d.client.AppsV1().DaemonSets(d.namespace).Get(ctx, ascendVNPUDSName, metav1.GetOptions{}); err == nil {
		return nil
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	var cfg ascendVNPUConfig
	if len(req.ModeConfig) > 0 {
		_ = json.Unmarshal(req.ModeConfig, &cfg)
	}
	if cfg.Template == "" {
		cfg.Template = "vir04"
	}
	ds := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ascendVNPUDSName,
			Namespace: d.namespace,
		},
		Spec: appsv1.DaemonSetSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app.kubernetes.io/name": ascendVNPUDSName},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app.kubernetes.io/name": ascendVNPUDSName},
				},
				Spec: corev1.PodSpec{
					NodeSelector: map[string]string{d.ModeLabelKey(): string(api.GPUModeVNPU)},
					Containers: []corev1.Container{
						{
							Name:  "ascend-vnpu-plugin",
							Image: "swr.cn-south-1.myhuaweicloud.com/ascendhub/ascend-k8sdeviceplugin:v6.0.0",
							Args:  []string{"-presetVirtualDevice=false", "-vnpuTemplate=" + cfg.Template},
						},
					},
				},
			},
		},
	}
	_, err := d.client.AppsV1().DaemonSets(d.namespace).Create(ctx, ds, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func (d *ascendVNPUDriver) IsTargetReadyOnNode(ctx context.Context, node *corev1.Node, _ api.SwitchRequest) (bool, string, error) {
	if q, ok := node.Status.Allocatable[resourceAscendNPUCore]; !ok || q.Cmp(resource.MustParse("0")) <= 0 {
		return false, fmt.Sprintf("waiting for %s allocatable on node %q", resourceAscendNPUCore, node.Name), nil
	}
	pods, err := d.client.CoreV1().Pods(d.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: labels.SelectorFromSet(labels.Set{"app.kubernetes.io/name": ascendVNPUDSName}).String(),
	})
	if err != nil {
		return false, "", err
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Spec.NodeName != node.Name || p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodRunning {
			continue
		}
		for _, c := range p.Status.Conditions {
			if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
				return true, "", nil
			}
		}
	}
	return false, fmt.Sprintf("waiting for %s pod Ready on node %q", ascendVNPUDSName, node.Name), nil
}

func TestPluggableAscendNPUPassthroughToVNPUSwitchAndDeviceStackCoexistence(t *testing.T) {
	const clusterID = "ascend-cluster-1"
	pgStore := memstore.New()

	ctrlMod, err := dpcontroller.NewModule(dpcontroller.Options{
		DesiredStore:  pgStore,
		ObservedStore: pgStore,
		Logger:        deviceplugin.NopLogger{},
	})
	if err != nil {
		t.Fatalf("dpcontroller.NewModule: %v", err)
	}

	npuIdle := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "npu-idle",
			UID:  types.UID("uid-npu-idle"),
		},
		Status: corev1.NodeStatus{
			Capacity:    corev1.ResourceList{resourceAscend910: resource.MustParse("8")},
			Allocatable: corev1.ResourceList{resourceAscend910: resource.MustParse("8")},
		},
	}
	npuBusy := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "npu-busy",
			UID:  types.UID("uid-npu-busy"),
		},
		Status: corev1.NodeStatus{
			Capacity:    corev1.ResourceList{resourceAscend910: resource.MustParse("8")},
			Allocatable: corev1.ResourceList{resourceAscend910: resource.MustParse("8")},
		},
	}
	busyMindIEPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "mindie-llm-0", Namespace: "ai"},
		Spec: corev1.PodSpec{
			NodeName: "npu-busy",
			Containers: []corev1.Container{
				{
					Name: "mindie",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{resourceAscend910: resource.MustParse("2")},
					},
				},
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	kubeClient := fake.NewSimpleClientset(npuIdle, npuBusy, busyMindIEPod)
	ascendDriver := newAscendVNPUDriver(kubeClient, api.DefaultPluginNamespace)

	mgrMod, err := dpmanager.NewModule(dpmanager.Options{
		ClusterID:       clusterID,
		KubeClient:      kubeClient,
		DesiredSource:   pgStore,
		ObservedSink:    pgStore,
		SyncInterval:    25 * time.Millisecond,
		ReportRetryBase: 10 * time.Millisecond,
		Features: dpmanager.FeatureToggles{
			DeviceStack:   true,
			GPUModeSwitch: true,
		},
		SwitchDrivers: []dpmanager.ModeSwitchDriver{ascendDriver},
		Defaults: dpmanager.LocalDefaults{
			RequeueInterval: 20 * time.Millisecond,
		},
		Logger: deviceplugin.NopLogger{},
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

	// Simulate K8s DaemonSet controller reacting to passthrough & vNPU DaemonSets and mode labels.
	go func() {
		ticker := time.NewTicker(15 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				// 1. Passthrough ascend-device-plugin-daemonset pods: schedule on passthrough nodes, evict on switching/vnpu nodes.
				if ds, err := kubeClient.AppsV1().DaemonSets(api.DefaultPluginNamespace).Get(ctx, ascendPassthroughDSName, metav1.GetOptions{}); err == nil {
					for _, nodeName := range []string{"npu-idle", "npu-busy"} {
						n, nErr := kubeClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
						if nErr != nil {
							continue
						}
						podName := "ascend-pt-" + nodeName
						mode := api.GPUMode(n.Labels[ascendDriver.ModeLabelKey()])
						if mode == api.GPUModeSwitching || mode == api.GPUModeVNPU {
							_ = kubeClient.CoreV1().Pods(api.DefaultPluginNamespace).Delete(ctx, podName, metav1.DeleteOptions{})
							continue
						}
						if _, pErr := kubeClient.CoreV1().Pods(api.DefaultPluginNamespace).Get(ctx, podName, metav1.GetOptions{}); apierrors.IsNotFound(pErr) {
							_, _ = kubeClient.CoreV1().Pods(api.DefaultPluginNamespace).Create(ctx, &corev1.Pod{
								ObjectMeta: metav1.ObjectMeta{
									Name:        podName,
									Namespace:   api.DefaultPluginNamespace,
									Labels:      ds.Spec.Template.Labels,
									Annotations: ds.Spec.Template.Annotations,
								},
								Spec: corev1.PodSpec{NodeName: nodeName, Containers: ds.Spec.Template.Spec.Containers},
								Status: corev1.PodStatus{
									Phase:      corev1.PodRunning,
									Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
								},
							}, metav1.CreateOptions{})
						}
					}
				}

				// 2. Virtualized ascend-vnpu-device-plugin pods: schedule on vnpu nodes & advertise huawei.com/npu-core.
				if ds, err := kubeClient.AppsV1().DaemonSets(api.DefaultPluginNamespace).Get(ctx, ascendVNPUDSName, metav1.GetOptions{}); err == nil {
					for _, nodeName := range []string{"npu-idle", "npu-busy"} {
						n, nErr := kubeClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
						if nErr != nil || n.Labels[ascendDriver.ModeLabelKey()] != string(api.GPUModeVNPU) {
							continue
						}
						podName := "ascend-vnpu-" + nodeName
						if _, pErr := kubeClient.CoreV1().Pods(api.DefaultPluginNamespace).Get(ctx, podName, metav1.GetOptions{}); apierrors.IsNotFound(pErr) {
							_, _ = kubeClient.CoreV1().Pods(api.DefaultPluginNamespace).Create(ctx, &corev1.Pod{
								ObjectMeta: metav1.ObjectMeta{
									Name:      podName,
									Namespace: api.DefaultPluginNamespace,
									Labels:    ds.Spec.Template.Labels,
								},
								Spec: corev1.PodSpec{NodeName: nodeName},
								Status: corev1.PodStatus{
									Phase:      corev1.PodRunning,
									Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
								},
							}, metav1.CreateOptions{})
						}
						if _, ok := n.Status.Allocatable[resourceAscendNPUCore]; !ok {
							upd := n.DeepCopy()
							upd.Status.Allocatable[resourceAscendNPUCore] = resource.MustParse("64")
							_, _ = kubeClient.CoreV1().Nodes().Update(ctx, upd, metav1.UpdateOptions{})
						}
					}
				}
			}
		}
	}()

	// Step 1: Ingest ARM Ascend hardware reports so DeviceStack installs default passthrough ascend-device-plugin-daemonset.
	for _, nodeName := range []string{"npu-idle", "npu-busy"} {
		if err := mgrMod.IngestHardwareReport(ctx, api.NodeHardwareReport{
			NodeName: nodeName,
			Arch:     api.CPUArchARM,
			Devices:  []api.AcceleratorDevice{{Vendor: api.VendorAscend, Count: 8}},
		}); err != nil {
			t.Fatalf("IngestHardwareReport(%s): %v", nodeName, err)
		}
	}
	waitUntil(t, 5*time.Second, "arm-ascend DeviceStack Ready on npu-idle", func() bool {
		st, _ := ctrlMod.GetNodeDeviceStack(ctx, clusterID, "npu-idle")
		return st != nil && st.Phase == "Ready" && st.ProfilesSummary == "arm-ascend"
	})

	// Verify DeviceStack automatically attached mode-exclusion affinity to ascend-device-plugin-daemonset!
	ptDS, err := kubeClient.AppsV1().DaemonSets(api.DefaultPluginNamespace).Get(ctx, ascendPassthroughDSName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get %s: %v", ascendPassthroughDSName, err)
	}
	if ptDS.Spec.Template.Spec.Affinity == nil || ptDS.Spec.Template.Spec.Affinity.NodeAffinity == nil {
		t.Fatalf("expected DeviceStack to attach mode-exclusion nodeAffinity on %s", ascendPassthroughDSName)
	}

	// Step 2: Submit Ascend NPU -> vNPU switch on npu-busy (occupied by mindie-llm-0) -> must terminate with DeviceInUse & rollback Cordon!
	if _, err := ctrlMod.SubmitNodeGPUModeSwitch(ctx, clusterID, api.SwitchRequest{
		TaskID:     "ascend-busy-1",
		NodeName:   "npu-busy",
		Vendor:     api.VendorAscend,
		TargetMode: api.GPUModeVNPU,
		ModeConfig: json.RawMessage(`{"template":"vir04"}`),
	}); err != nil {
		t.Fatalf("SubmitNodeGPUModeSwitch(npu-busy): %v", err)
	}
	waitUntil(t, 5*time.Second, "npu-busy Terminated with DeviceInUse", func() bool {
		st, _ := ctrlMod.GetNodeSwitchStatus(ctx, clusterID, "npu-busy")
		return st != nil && st.Phase == api.PhaseTerminated && st.Reason == api.ReasonDeviceInUse && len(st.OccupyingPods) == 1
	})
	busyNodeAfter, _ := kubeClient.CoreV1().Nodes().Get(ctx, "npu-busy", metav1.GetOptions{})
	if busyNodeAfter.Spec.Unschedulable {
		t.Fatal("expected temporary cordon rolled back on busy npu-busy node")
	}

	// Step 3: Submit Ascend NPU -> vNPU switch on npu-idle -> must complete cleanly and uncordon!
	if _, err := ctrlMod.SubmitNodeGPUModeSwitch(ctx, clusterID, api.SwitchRequest{
		TaskID:     "ascend-idle-1",
		NodeName:   "npu-idle",
		Vendor:     api.VendorAscend,
		TargetMode: api.GPUModeVNPU,
		ModeConfig: json.RawMessage(`{"template":"vir08"}`),
	}); err != nil {
		t.Fatalf("SubmitNodeGPUModeSwitch(npu-idle): %v", err)
	}
	waitUntil(t, 5*time.Second, "npu-idle Succeeded switching to vnpu", func() bool {
		st, _ := ctrlMod.GetNodeSwitchStatus(ctx, clusterID, "npu-idle")
		return st != nil && st.Phase == api.PhaseSucceeded && st.CurrentMode == api.GPUModeVNPU
	})

	idleNodeAfter, _ := kubeClient.CoreV1().Nodes().Get(ctx, "npu-idle", metav1.GetOptions{})
	if idleNodeAfter.Spec.Unschedulable {
		t.Fatal("expected temporary cordon released after vnpu switch succeeded")
	}
	if idleNodeAfter.Labels[ascendDriver.ModeLabelKey()] != string(api.GPUModeVNPU) {
		t.Fatalf("expected node label %s=vnpu, got %q", ascendDriver.ModeLabelKey(), idleNodeAfter.Labels[ascendDriver.ModeLabelKey()])
	}

	// Step 4: Trigger another DeviceStack hardware report on npu-idle AFTER switching to vnpu!
	// DeviceStack MUST stay Ready (skipping passthrough component with NodeInVirtualizedMode) instead of fighting AscendVNPUDriver!
	if err := mgrMod.IngestHardwareReport(ctx, api.NodeHardwareReport{
		NodeName:  "npu-idle",
		ReportSeq: 2,
		Arch:      api.CPUArchARM,
		Devices:   []api.AcceleratorDevice{{Vendor: api.VendorAscend, Count: 8}},
	}); err != nil {
		t.Fatalf("second IngestHardwareReport(npu-idle): %v", err)
	}
	waitUntil(t, 5*time.Second, "DeviceStack stays Ready with NodeInVirtualizedMode on npu-idle", func() bool {
		st, _ := ctrlMod.GetNodeDeviceStack(ctx, clusterID, "npu-idle")
		return st != nil && st.Phase == "Ready" && len(st.Components) == 1 && st.Components[0].Reason == "NodeInVirtualizedMode"
	})
}
