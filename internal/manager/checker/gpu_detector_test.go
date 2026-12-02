package checker

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestDefaultGPUDetectorIsNvidiaNode(t *testing.T) {
	detector := NewDefaultGPUDetector()
	ctx := context.Background()

	tests := []struct {
		name string
		node *corev1.Node
		want bool
	}{
		{
			name: "nil node returns false",
			node: nil,
			want: false,
		},
		{
			name: "nvidia gpu present label true",
			node: &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name:   "node-1",
					Labels: map[string]string{"nvidia.com/gpu.present": "true"},
				},
			},
			want: true,
		},
		{
			name: "nvidia gpu present label false is not nvidia",
			node: &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name:   "node-1",
					Labels: map[string]string{"nvidia.com/gpu.present": "false"},
				},
			},
			want: false,
		},
		{
			name: "nfd pci 10de label indicates nvidia",
			node: &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name:   "node-2",
					Labels: map[string]string{"feature.node.kubernetes.io/pci-10de.present": "true"},
				},
			},
			want: true,
		},
		{
			name: "nvidia gpu product label indicates nvidia",
			node: &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name:   "node-3",
					Labels: map[string]string{"nvidia.com/gpu.product": "NVIDIA-A100-SXM4-80GB"},
				},
			},
			want: true,
		},
		{
			name: "nvidia capacity resource indicates nvidia",
			node: &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "node-4"},
				Status: corev1.NodeStatus{
					Capacity: corev1.ResourceList{
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("2"),
					},
				},
			},
			want: true,
		},
		{
			name: "zero nvidia capacity is not nvidia",
			node: &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "node-5"},
				Status: corev1.NodeStatus{
					Capacity: corev1.ResourceList{
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("0"),
					},
				},
			},
			want: false,
		},
		{
			name: "volcano vgpu capacity indicates nvidia",
			node: &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "node-6"},
				Status: corev1.NodeStatus{
					Allocatable: corev1.ResourceList{
						corev1.ResourceName("volcano.sh/vgpu-number"): resource.MustParse("20"),
					},
				},
			},
			want: true,
		},
		{
			name: "amd gpu node returns false",
			node: &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name:   "amd-node",
					Labels: map[string]string{"feature.node.kubernetes.io/pci-1002.present": "true"},
				},
				Status: corev1.NodeStatus{
					Capacity: corev1.ResourceList{
						corev1.ResourceName("amd.com/gpu"): resource.MustParse("4"),
					},
				},
			},
			want: false,
		},
		{
			name: "cpu only node returns false",
			node: &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "cpu-node"},
				Status: corev1.NodeStatus{
					Capacity: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("16"),
						corev1.ResourceMemory: resource.MustParse("64Gi"),
					},
				},
			},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, reason := detector.IsNvidiaNode(ctx, tc.node)
			if got != tc.want {
				t.Fatalf("IsNvidiaNode() = %v (reason=%q), want %v", got, reason, tc.want)
			}
			if reason == "" {
				t.Fatalf("expected non-empty diagnostic reason")
			}
		})
	}
}
