package checker

import (
	"context"
	"fmt"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/kubernetes"
)

const (
	defaultPluginNamespace = "kube-system"
	nvidiaMIGPrefix        = "nvidia.com/mig-"
)

// DefaultGPUResourceNames lists the Kubernetes resource names checked for GPU occupancy.
var DefaultGPUResourceNames = []corev1.ResourceName{
	ResourceNvidiaGPU,
	ResourceVolcanoVGPUNum,
	ResourceVolcanoVGPUMem,
	ResourceVolcanoVGPUMemPc,
	ResourceVolcanoVGPUCores,
}

// OccupancyChecker finds active Pods occupying GPUs on a target node.
type OccupancyChecker interface {
	FindOccupyingPods(ctx context.Context, nodeName string) ([]string, error)
}

// ResourceOccupancyConfig parameterizes KubeOccupancyChecker for any accelerator vendor
// (e.g., NVIDIA GPU, Huawei Ascend NPU, Hygon DCU, MetaX GPU).
type ResourceOccupancyConfig struct {
	PluginNamespace  string
	ResourceNames    []corev1.ResourceName
	ResourcePrefixes []string
	// ExemptPodLabels maps label key -> accepted values for device-plugin pods in PluginNamespace
	// that should not be treated as business workloads occupying the accelerator.
	ExemptPodLabels map[string][]string
}

// KubeOccupancyChecker inspects Pods scheduled to a node via the Kubernetes API.
type KubeOccupancyChecker struct {
	client           kubernetes.Interface
	pluginNamespace  string
	resourceNames    []corev1.ResourceName
	resourcePrefixes []string
	exemptPodLabels  map[string][]string
}

// NewKubeOccupancyChecker creates a KubeOccupancyChecker with default NVIDIA GPU/vGPU resource keys.
func NewKubeOccupancyChecker(client kubernetes.Interface, pluginNamespace ...string) *KubeOccupancyChecker {
	ns := defaultPluginNamespace
	if len(pluginNamespace) > 0 && strings.TrimSpace(pluginNamespace[0]) != "" {
		ns = pluginNamespace[0]
	}
	return NewResourceOccupancyChecker(client, ResourceOccupancyConfig{
		PluginNamespace:  ns,
		ResourceNames:    DefaultGPUResourceNames,
		ResourcePrefixes: []string{nvidiaMIGPrefix},
		ExemptPodLabels: map[string][]string{
			"name": {"nvidia-device-plugin-ds", "volcano-device-plugin"},
		},
	})
}

// NewResourceOccupancyChecker creates a vendor-agnostic KubeOccupancyChecker configured by cfg.
func NewResourceOccupancyChecker(client kubernetes.Interface, cfg ResourceOccupancyConfig) *KubeOccupancyChecker {
	ns := strings.TrimSpace(cfg.PluginNamespace)
	if ns == "" {
		ns = defaultPluginNamespace
	}
	exempt := make(map[string][]string, len(cfg.ExemptPodLabels))
	for k, vals := range cfg.ExemptPodLabels {
		exempt[k] = append([]string(nil), vals...)
	}
	return &KubeOccupancyChecker{
		client:           client,
		pluginNamespace:  ns,
		resourceNames:    append([]corev1.ResourceName(nil), cfg.ResourceNames...),
		resourcePrefixes: append([]string(nil), cfg.ResourcePrefixes...),
		exemptPodLabels:  exempt,
	}
}

// FindOccupyingPods returns a sorted list of "namespace/podName" for all non-terminal,
// non-device-plugin Pods on nodeName that request or limit any GPU or MIG resource.
func (c *KubeOccupancyChecker) FindOccupyingPods(ctx context.Context, nodeName string) ([]string, error) {
	selector := fields.OneTermEqualSelector("spec.nodeName", nodeName).String()
	podList, err := c.client.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
		FieldSelector: selector,
	})
	if err != nil {
		return nil, fmt.Errorf("list pods on node %q: %w", nodeName, err)
	}

	var occupying []string
	for i := range podList.Items {
		pod := &podList.Items[i]
		// Defensive check: fake.Clientset does not filter by FieldSelector.
		if pod.Spec.NodeName != nodeName {
			continue
		}
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		if c.isDevicePluginPod(pod) {
			continue
		}
		if c.podUsesGPU(pod) {
			occupying = append(occupying, fmt.Sprintf("%s/%s", pod.Namespace, pod.Name))
		}
	}

	sort.Strings(occupying)
	return occupying, nil
}

func (c *KubeOccupancyChecker) podUsesGPU(pod *corev1.Pod) bool {
	checkList := func(list corev1.ResourceList) bool {
		for _, resName := range c.resourceNames {
			if hasPositiveResource(list, resName) {
				return true
			}
		}
		for resName, qty := range list {
			if qty.Cmp(zeroQuantity) <= 0 {
				continue
			}
			for _, prefix := range c.resourcePrefixes {
				if prefix != "" && strings.HasPrefix(string(resName), prefix) {
					return true
				}
			}
		}
		return false
	}

	checkContainers := func(containers []corev1.Container) bool {
		for _, ctr := range containers {
			if checkList(ctr.Resources.Limits) || checkList(ctr.Resources.Requests) {
				return true
			}
		}
		return false
	}

	return checkContainers(pod.Spec.Containers) || checkContainers(pod.Spec.InitContainers)
}

func (c *KubeOccupancyChecker) isDevicePluginPod(pod *corev1.Pod) bool {
	if pod.Namespace != c.pluginNamespace || pod.Labels == nil {
		return false
	}
	for k, vals := range c.exemptPodLabels {
		got, ok := pod.Labels[k]
		if !ok {
			continue
		}
		for _, want := range vals {
			if got == want {
				return true
			}
		}
	}
	return false
}
