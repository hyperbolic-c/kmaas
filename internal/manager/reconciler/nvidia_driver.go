package reconciler

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
)

var _ ModeSwitchDriver = (*NvidiaVolcanoDriver)(nil)

// NvidiaVolcanoDriver implements ModeSwitchDriver for transitioning NVIDIA GPU nodes
// from nvidia-device-plugin-daemonset (passthrough) to volcano-device-plugin (vgpu).
type NvidiaVolcanoDriver struct {
	client                   kubernetes.Interface
	namespace                string
	volcanoImage             string
	runtimeClassName         string
	passthroughDaemonSetName string
	passthroughPodLabelKey   string
	passthroughPodLabelValue string
	passthroughMu            *sync.Mutex
	gpuDetector              checker.GPUDetector
	occupancy                checker.OccupancyChecker
}

// NewNvidiaVolcanoDriver constructs the built-in NVIDIA passthrough -> Volcano vGPU switch driver.
func NewNvidiaVolcanoDriver(client kubernetes.Interface, cfg Config) *NvidiaVolcanoDriver {
	return &NvidiaVolcanoDriver{
		client:                   client,
		namespace:                cfg.Namespace,
		volcanoImage:             cfg.VolcanoImage,
		runtimeClassName:         cfg.RuntimeClassName,
		passthroughDaemonSetName: cfg.PassthroughDaemonSetName,
		passthroughPodLabelKey:   cfg.PassthroughPodLabelKey,
		passthroughPodLabelValue: cfg.PassthroughPodLabelValue,
		passthroughMu:            cfg.PassthroughMu,
		gpuDetector:              cfg.GPUDetector,
		occupancy:                cfg.Occupancy,
	}
}

func (d *NvidiaVolcanoDriver) Name() string                  { return "nvidia-volcano-vgpu" }
func (d *NvidiaVolcanoDriver) Vendor() api.AcceleratorVendor { return api.VendorNVIDIA }
func (d *NvidiaVolcanoDriver) ModeLabelKey() string          { return api.NodeGPUModeLabel }
func (d *NvidiaVolcanoDriver) DeviceInUseReason() string     { return api.ReasonGPUInUse }

func (d *NvidiaVolcanoDriver) Supports(_ api.GPUMode, toMode api.GPUMode) bool {
	return toMode == api.GPUModeVGPU
}

func (d *NvidiaVolcanoDriver) ValidateRequest(req api.SwitchRequest) error {
	return req.Validate()
}

func (d *NvidiaVolcanoDriver) CurrentMode(node *corev1.Node) api.GPUMode {
	if node == nil {
		return ""
	}
	if mode := api.GPUMode(node.Labels[api.NodeGPUModeLabel]); mode != "" {
		return mode
	}
	if qty, ok := node.Status.Allocatable[checker.ResourceVolcanoVGPUNum]; ok && qty.Cmp(resource.MustParse("0")) > 0 {
		return api.GPUModeVGPU
	}
	if qty, ok := node.Status.Allocatable[checker.ResourceNvidiaGPU]; ok && qty.Cmp(resource.MustParse("0")) > 0 {
		return api.GPUModePassthrough
	}
	return ""
}

func (d *NvidiaVolcanoDriver) DetectHardware(ctx context.Context, node *corev1.Node) (bool, string, string) {
	ok, detail := d.gpuDetector.IsNvidiaNode(ctx, node)
	if !ok {
		return false, api.ReasonNonNvidiaGPU, detail
	}
	return true, "", detail
}

func (d *NvidiaVolcanoDriver) CheckExternalConflict(ctx context.Context, node *corev1.Node, _ api.SwitchRequest) (string, error) {
	extPod, err := d.findExternalNvidiaPluginPodOnNode(ctx, node.Name)
	if err != nil {
		return "", err
	}
	if extPod != "" {
		return fmt.Sprintf("node %q is managed by external NVIDIA device plugin pod %s; remove or exclude it before switching to vgpu", node.Name, extPod), nil
	}
	return "", nil
}

func (d *NvidiaVolcanoDriver) ValidateClusterGuards(ctx context.Context, node *corev1.Node, req api.SwitchRequest) (string, string, error) {
	if req.EffectiveUninstallStrategy() != api.UninstallStrategyDeleteDaemonSet {
		return "", "", nil
	}
	otherNodes, err := d.findOtherPassthroughNvidiaNodes(ctx, node.Name)
	if err != nil {
		return "", "", err
	}
	if len(otherNodes) > 0 {
		return api.ReasonUnsupportedTransition,
			fmt.Sprintf("delete-daemonset refused: other passthrough NVIDIA nodes still exist (%s); use node-scoped strategy",
				strings.Join(otherNodes, ", ")), nil
	}
	return "", "", nil
}

func (d *NvidiaVolcanoDriver) FindOccupyingPods(ctx context.Context, nodeName string) ([]string, error) {
	return d.occupancy.FindOccupyingPods(ctx, nodeName)
}

func (d *NvidiaVolcanoDriver) DeactivateSource(ctx context.Context, node *corev1.Node, req api.SwitchRequest) error {
	_, err := d.uninstallPassthroughPlugin(ctx, node.Name, req.EffectiveUninstallStrategy())
	return err
}

func (d *NvidiaVolcanoDriver) IsSourceActiveOnNode(ctx context.Context, nodeName string) (bool, string, error) {
	hasOldPod, err := d.hasPluginPodOnNode(ctx, nodeName, d.passthroughPodLabelKey, d.passthroughPodLabelValue)
	if err != nil {
		return false, "", err
	}
	if hasOldPod {
		return true, fmt.Sprintf("waiting for %s pod on node %q to terminate", d.passthroughDaemonSetName, nodeName), nil
	}
	extPod, err := d.findExternalNvidiaPluginPodOnNode(ctx, nodeName)
	if err != nil {
		return false, "", err
	}
	if extPod != "" {
		return true, fmt.Sprintf("waiting for external NVIDIA device plugin pod %s on node %q to terminate", extPod, nodeName), nil
	}
	return false, "", nil
}

func (d *NvidiaVolcanoDriver) ActivateTarget(ctx context.Context, node *corev1.Node, req api.SwitchRequest) error {
	effectiveRuntimeClass := d.runtimeClassName
	if effectiveRuntimeClass == "" {
		// Reload latest node annotations in case DeactivateSource just persisted inherited RuntimeClassName.
		if latest, err := d.client.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{}); err == nil && latest.Annotations != nil {
			effectiveRuntimeClass = latest.Annotations[annotationInheritedRuntimeClass]
		} else if node.Annotations != nil {
			effectiveRuntimeClass = node.Annotations[annotationInheritedRuntimeClass]
		}
	}
	return d.reconcileVolcanoStack(ctx, node.Name, req.EffectiveVGPUConfig(), effectiveRuntimeClass)
}

func (d *NvidiaVolcanoDriver) IsTargetReadyOnNode(ctx context.Context, node *corev1.Node, _ api.SwitchRequest) (bool, string, error) {
	ready, err := d.isVolcanoReadyOnNode(ctx, node)
	if err != nil {
		return false, "", err
	}
	if !ready {
		return false, fmt.Sprintf("waiting for %s pod Ready and %s allocatable on node %q",
			manifests.VolcanoDaemonSetName, checker.ResourceVolcanoVGPUNum, node.Name), nil
	}
	return true, "", nil
}

// --- NVIDIA / Volcano internal helpers ---

func (d *NvidiaVolcanoDriver) findOtherPassthroughNvidiaNodes(ctx context.Context, targetNode string) ([]string, error) {
	nodeList, err := d.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list nodes for delete-daemonset guard: %w", err)
	}
	var others []string
	for i := range nodeList.Items {
		n := &nodeList.Items[i]
		if n.Name == targetNode {
			continue
		}
		if n.Labels[api.NodeGPUModeLabel] == string(api.GPUModeVGPU) {
			continue
		}
		if isNvidia, _ := d.gpuDetector.IsNvidiaNode(ctx, n); isNvidia {
			others = append(others, n.Name)
		}
	}
	return others, nil
}

func (d *NvidiaVolcanoDriver) persistInheritedRuntimeClass(ctx context.Context, nodeName, runtimeClass string) error {
	if strings.TrimSpace(runtimeClass) == "" {
		return nil
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		n, err := d.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if n.Annotations != nil && n.Annotations[annotationInheritedRuntimeClass] == runtimeClass {
			return nil
		}
		updated := n.DeepCopy()
		if updated.Annotations == nil {
			updated.Annotations = map[string]string{}
		}
		updated.Annotations[annotationInheritedRuntimeClass] = runtimeClass
		_, err = d.client.CoreV1().Nodes().Update(ctx, updated, metav1.UpdateOptions{})
		return err
	})
}

func (d *NvidiaVolcanoDriver) recordPassthroughDeletedState(ctx context.Context) error {
	cmClient := d.client.CoreV1().ConfigMaps(d.namespace)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing, err := cmClient.Get(ctx, manifests.PassthroughStateConfigMapName, metav1.GetOptions{})
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return err
			}
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      manifests.PassthroughStateConfigMapName,
					Namespace: d.namespace,
					Labels: map[string]string{
						manifests.LabelManagedBy: manifests.ManagedByMaasManager,
					},
				},
				Data: map[string]string{
					manifests.StateKeyPassthroughDeleted: "true",
				},
			}
			_, createErr := cmClient.Create(ctx, cm, metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(createErr) {
				return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, manifests.PassthroughStateConfigMapName, createErr)
			}
			return createErr
		}
		if existing.Data != nil && existing.Data[manifests.StateKeyPassthroughDeleted] == "true" {
			return nil
		}
		updated := existing.DeepCopy()
		if updated.Data == nil {
			updated.Data = map[string]string{}
		}
		updated.Data[manifests.StateKeyPassthroughDeleted] = "true"
		_, err = cmClient.Update(ctx, updated, metav1.UpdateOptions{})
		return err
	})
}

func (d *NvidiaVolcanoDriver) uninstallPassthroughPlugin(ctx context.Context, nodeName string, strategy api.UninstallStrategy) (string, error) {
	dsClient := d.client.AppsV1().DaemonSets(d.namespace)
	var runtimeClass string

	if strategy == api.UninstallStrategyDeleteDaemonSet {
		d.passthroughMu.Lock()
		defer d.passthroughMu.Unlock()

		ds, err := dsClient.Get(ctx, d.passthroughDaemonSetName, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return "", fmt.Errorf("get passthrough daemonset before delete: %w", err)
		}
		if err == nil && ds.Spec.Template.Spec.RuntimeClassName != nil {
			runtimeClass = *ds.Spec.Template.Spec.RuntimeClassName
			if persistErr := d.persistInheritedRuntimeClass(ctx, nodeName, runtimeClass); persistErr != nil {
				return "", fmt.Errorf("persist inherited runtimeClassName on node %q: %w", nodeName, persistErr)
			}
		}
		if stateErr := d.recordPassthroughDeletedState(ctx); stateErr != nil {
			return "", fmt.Errorf("persist passthrough delete intent: %w", stateErr)
		}
		if err == nil {
			delErr := dsClient.Delete(ctx, d.passthroughDaemonSetName, metav1.DeleteOptions{})
			if delErr != nil && !apierrors.IsNotFound(delErr) {
				return "", fmt.Errorf("delete passthrough daemonset: %w", delErr)
			}
		}
		return runtimeClass, nil
	}

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		ds, err := dsClient.Get(ctx, d.passthroughDaemonSetName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		if ds.Spec.Template.Spec.RuntimeClassName != nil {
			runtimeClass = *ds.Spec.Template.Spec.RuntimeClassName
		}
		updated := ds.DeepCopy()
		if manifests.EnsureExcludeVGPUNodesAffinity(updated) {
			if _, err := dsClient.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return "", fmt.Errorf("patch passthrough daemonset nodeAffinity: %w", err)
	}
	if runtimeClass != "" {
		if persistErr := d.persistInheritedRuntimeClass(ctx, nodeName, runtimeClass); persistErr != nil {
			return "", fmt.Errorf("persist inherited runtimeClassName on node %q: %w", nodeName, persistErr)
		}
	}
	return runtimeClass, nil
}

func (d *NvidiaVolcanoDriver) reconcileVolcanoStack(ctx context.Context, nodeName string, vgpuCfg api.VGPUConfig, runtimeClass string) error {
	ns := d.namespace

	cmClient := d.client.CoreV1().ConfigMaps(ns)
	if _, err := cmClient.Get(ctx, manifests.VolcanoDeviceConfigMapName, metav1.GetOptions{}); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("get %s configmap: %w", manifests.VolcanoDeviceConfigMapName, err)
		}
		if _, err := cmClient.Create(ctx, manifests.BuildVolcanoDeviceConfigMap(ns), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create %s configmap: %w", manifests.VolcanoDeviceConfigMapName, err)
		}
	}

	if err := d.reconcileVolcanoNodeConfigMap(ctx, nodeName, vgpuCfg); err != nil {
		return err
	}

	saClient := d.client.CoreV1().ServiceAccounts(ns)
	if _, err := saClient.Get(ctx, manifests.VolcanoServiceAccountName, metav1.GetOptions{}); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("get %s serviceaccount: %w", manifests.VolcanoServiceAccountName, err)
		}
		if _, err := saClient.Create(ctx, manifests.BuildVolcanoServiceAccount(ns), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create %s serviceaccount: %w", manifests.VolcanoServiceAccountName, err)
		}
	}

	crClient := d.client.RbacV1().ClusterRoles()
	if _, err := crClient.Get(ctx, manifests.VolcanoClusterRoleName, metav1.GetOptions{}); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("get %s clusterrole: %w", manifests.VolcanoClusterRoleName, err)
		}
		if _, err := crClient.Create(ctx, manifests.BuildVolcanoClusterRole(), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create %s clusterrole: %w", manifests.VolcanoClusterRoleName, err)
		}
	}

	crbClient := d.client.RbacV1().ClusterRoleBindings()
	if _, err := crbClient.Get(ctx, manifests.VolcanoClusterRoleBindingName, metav1.GetOptions{}); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("get %s clusterrolebinding: %w", manifests.VolcanoClusterRoleBindingName, err)
		}
		if _, err := crbClient.Create(ctx, manifests.BuildVolcanoClusterRoleBinding(ns), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create %s clusterrolebinding: %w", manifests.VolcanoClusterRoleBindingName, err)
		}
	}

	dsClient := d.client.AppsV1().DaemonSets(ns)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existingDS, err := dsClient.Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{})
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return err
			}
			_, err = dsClient.Create(ctx, manifests.BuildVolcanoDaemonSet(ns, d.volcanoImage, runtimeClass), metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(err) {
				return apierrors.NewConflict(schema.GroupResource{Group: "apps", Resource: "daemonsets"}, manifests.VolcanoDaemonSetName, err)
			}
			return err
		}

		updatedDS := existingDS.DeepCopy()
		if manifests.EnsureVolcanoSchedulingGuard(updatedDS) {
			_, err = dsClient.Update(ctx, updatedDS, metav1.UpdateOptions{})
			return err
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("reconcile %s daemonset: %w", manifests.VolcanoDaemonSetName, err)
	}

	return nil
}

func (d *NvidiaVolcanoDriver) reconcileVolcanoNodeConfigMap(ctx context.Context, nodeName string, vgpuCfg api.VGPUConfig) error {
	cmClient := d.client.CoreV1().ConfigMaps(d.namespace)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existingNodeCM, err := cmClient.Get(ctx, manifests.VolcanoNodeConfigMapName, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if apierrors.IsNotFound(err) {
			existingNodeCM = nil
		}

		desiredNodeCM, err := manifests.BuildVolcanoNodeConfigMap(d.namespace, existingNodeCM, nodeName, vgpuCfg)
		if err != nil {
			return err
		}

		if existingNodeCM == nil {
			_, err := cmClient.Create(ctx, desiredNodeCM, metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(err) {
				return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, manifests.VolcanoNodeConfigMapName, err)
			}
			return err
		}

		if existingNodeCM.Data["config.json"] == desiredNodeCM.Data["config.json"] {
			return nil
		}
		_, err = cmClient.Update(ctx, desiredNodeCM, metav1.UpdateOptions{})
		return err
	})
	if err != nil {
		return fmt.Errorf("reconcile %s configmap: %w", manifests.VolcanoNodeConfigMapName, err)
	}
	return nil
}

func (d *NvidiaVolcanoDriver) findExternalNvidiaPluginPodOnNode(ctx context.Context, nodeName string) (string, error) {
	podList, err := d.client.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", nodeName).String(),
	})
	if err != nil {
		return "", fmt.Errorf("list pods on node %q for external plugin check: %w", nodeName, err)
	}
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.Spec.NodeName != nodeName {
			continue
		}
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		if pod.Namespace == d.namespace && pod.Labels[d.passthroughPodLabelKey] == d.passthroughPodLabelValue {
			continue
		}
		if manifests.IsNvidiaPassthroughPod(pod, d.passthroughPodLabelKey, d.passthroughPodLabelValue) {
			return fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), nil
		}
	}
	return "", nil
}

func (d *NvidiaVolcanoDriver) hasPluginPodOnNode(ctx context.Context, nodeName, labelKey, labelVal string) (bool, error) {
	podList, err := d.client.CoreV1().Pods(d.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: labels.SelectorFromSet(labels.Set{labelKey: labelVal}).String(),
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", nodeName).String(),
	})
	if err != nil {
		return false, fmt.Errorf("list plugin pods (%s=%s) on node %q: %w", labelKey, labelVal, nodeName, err)
	}
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.Spec.NodeName != nodeName {
			continue
		}
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		return true, nil
	}
	return false, nil
}

func (d *NvidiaVolcanoDriver) isVolcanoReadyOnNode(ctx context.Context, node *corev1.Node) (bool, error) {
	qty, ok := node.Status.Allocatable[checker.ResourceVolcanoVGPUNum]
	if !ok || qty.Cmp(resource.MustParse("0")) <= 0 {
		return false, nil
	}

	podList, err := d.client.CoreV1().Pods(d.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: labels.SelectorFromSet(labels.Set{
			manifests.VolcanoPodLabelKey: manifests.VolcanoPodLabelValue,
		}).String(),
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", node.Name).String(),
	})
	if err != nil {
		return false, fmt.Errorf("list volcano pods on node %q: %w", node.Name, err)
	}

	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.Spec.NodeName != node.Name {
			continue
		}
		if pod.DeletionTimestamp != nil {
			continue
		}
		if pod.Status.Phase != corev1.PodRunning {
			continue
		}
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
				return true, nil
			}
		}
	}
	return false, nil
}
