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

// KubeOccupancyChecker inspects Pods scheduled to a node via the Kubernetes API.
type KubeOccupancyChecker struct {
	client          kubernetes.Interface
	pluginNamespace string
	resourceNames   []corev1.ResourceName
}

// NewKubeOccupancyChecker creates a KubeOccupancyChecker with default GPU resource keys.
func NewKubeOccupancyChecker(client kubernetes.Interface, pluginNamespace ...string) *KubeOccupancyChecker {
	ns := defaultPluginNamespace
	if len(pluginNamespace) > 0 && strings.TrimSpace(pluginNamespace[0]) != "" {
		ns = pluginNamespace[0]
	}
	return &KubeOccupancyChecker{
		client:          client,
		pluginNamespace: ns,
		resourceNames:   append([]corev1.ResourceName(nil), DefaultGPUResourceNames...),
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
			if strings.HasPrefix(string(resName), nvidiaMIGPrefix) && qty.Cmp(zeroQuantity) > 0 {
				return true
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
	if pod.Namespace != c.pluginNamespace {
		return false
	}
	switch pod.Labels["name"] {
	case "nvidia-device-plugin-ds", "volcano-device-plugin":
		return true
	default:
		return false
	}
}
