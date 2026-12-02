package checker

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const (
	// LabelNvidiaGPUPresent is set by NVIDIA GPU Feature Discovery / GPU Operator.
	LabelNvidiaGPUPresent = "nvidia.com/gpu.present"
	// LabelNvidiaGPUProduct carries the detected NVIDIA GPU model name.
	LabelNvidiaGPUProduct = "nvidia.com/gpu.product"
	// LabelNFDPCI10DEPresent is set by Node Feature Discovery when an NVIDIA PCI device (vendor 10de) exists.
	LabelNFDPCI10DEPresent = "feature.node.kubernetes.io/pci-10de.present"

	ResourceNvidiaGPU        = corev1.ResourceName("nvidia.com/gpu")
	ResourceVolcanoVGPUNum   = corev1.ResourceName("volcano.sh/vgpu-number")
	ResourceVolcanoVGPUMem   = corev1.ResourceName("volcano.sh/vgpu-memory")
	ResourceVolcanoVGPUMemPc = corev1.ResourceName("volcano.sh/vgpu-memory-percentage")
	ResourceVolcanoVGPUCores = corev1.ResourceName("volcano.sh/vgpu-cores")
)

// GPUDetector checks whether a Kubernetes node has NVIDIA GPUs.
type GPUDetector interface {
	IsNvidiaNode(ctx context.Context, node *corev1.Node) (bool, string)
}

// DefaultGPUDetector inspects standard NVIDIA labels and GPU resources on a Node object.
type DefaultGPUDetector struct{}

// NewDefaultGPUDetector constructs a DefaultGPUDetector.
func NewDefaultGPUDetector() *DefaultGPUDetector {
	return &DefaultGPUDetector{}
}

// IsNvidiaNode returns true if the node advertises NVIDIA GPU labels or positive NVIDIA/Volcano vGPU capacity.
func (d *DefaultGPUDetector) IsNvidiaNode(_ context.Context, node *corev1.Node) (bool, string) {
	if node == nil {
		return false, "node object is nil"
	}

	if strings.EqualFold(node.Labels[LabelNvidiaGPUPresent], "true") {
		return true, fmt.Sprintf("matched node label %s=true", LabelNvidiaGPUPresent)
	}
	if strings.EqualFold(node.Labels[LabelNFDPCI10DEPresent], "true") {
		return true, fmt.Sprintf("matched node label %s=true", LabelNFDPCI10DEPresent)
	}
	if product := strings.TrimSpace(node.Labels[LabelNvidiaGPUProduct]); product != "" {
		return true, fmt.Sprintf("matched node label %s=%s", LabelNvidiaGPUProduct, product)
	}

	for _, resName := range []corev1.ResourceName{ResourceNvidiaGPU, ResourceVolcanoVGPUNum} {
		if hasPositiveResource(node.Status.Capacity, resName) {
			return true, fmt.Sprintf("matched node capacity %s", resName)
		}
		if hasPositiveResource(node.Status.Allocatable, resName) {
			return true, fmt.Sprintf("matched node allocatable %s", resName)
		}
	}

	return false, fmt.Sprintf("node %q has no NVIDIA GPU labels or NVIDIA/vGPU resources", node.Name)
}

var zeroQuantity = resource.MustParse("0")

func hasPositiveResource(list corev1.ResourceList, name corev1.ResourceName) bool {
	if list == nil {
		return false
	}
	qty, ok := list[name]
	if !ok {
		return false
	}
	return qty.Cmp(zeroQuantity) > 0
}
