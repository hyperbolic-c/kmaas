package checker

import (
	"context"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
)

func TestKubeOccupancyCheckerFindOccupyingPods(t *testing.T) {
	ctx := context.Background()

	makePod := func(ns, name, node string, phase corev1.PodPhase, labels map[string]string, limits, initLimits corev1.ResourceList) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: ns,
				Name:      name,
				Labels:    labels,
			},
			Spec: corev1.PodSpec{
				NodeName: node,
				Containers: []corev1.Container{
					{
						Name: "main",
						Resources: corev1.ResourceRequirements{
							Limits: limits,
						},
					},
				},
			},
			Status: corev1.PodStatus{Phase: phase},
		}
		if initLimits != nil {
			p.Spec.InitContainers = []corev1.Container{
				{
					Name: "init",
					Resources: corev1.ResourceRequirements{
						Limits: initLimits,
					},
				},
			}
		}
		return p
	}

	tests := []struct {
		name     string
		nodeName string
		pods     []runtime.Object
		want     []string
	}{
		{
			name:     "no pods on node",
			nodeName: "gpu-node-1",
			want:     nil,
		},
		{
			name:     "ignores cpu-only pods and pods on other nodes",
			nodeName: "gpu-node-1",
			pods: []runtime.Object{
				makePod("default", "web", "gpu-node-1", corev1.PodRunning, nil, corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1"),
				}, nil),
				makePod("default", "other-gpu-pod", "gpu-node-2", corev1.PodRunning, nil, corev1.ResourceList{
					corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
				}, nil),
			},
			want: nil,
		},
		{
			name:     "ignores succeeded and failed gpu pods",
			nodeName: "gpu-node-1",
			pods: []runtime.Object{
				makePod("default", "done-job", "gpu-node-1", corev1.PodSucceeded, nil, corev1.ResourceList{
					corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
				}, nil),
				makePod("default", "failed-job", "gpu-node-1", corev1.PodFailed, nil, corev1.ResourceList{
					corev1.ResourceName("volcano.sh/vgpu-number"): resource.MustParse("1"),
				}, nil),
			},
			want: nil,
		},
		{
			name:     "ignores device plugin pods themselves",
			nodeName: "gpu-node-1",
			pods: []runtime.Object{
				makePod("kube-system", "nvidia-device-plugin-abc", "gpu-node-1", corev1.PodRunning,
					map[string]string{"name": "nvidia-device-plugin-ds"},
					corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}, nil),
				makePod("kube-system", "volcano-device-plugin-xyz", "gpu-node-1", corev1.PodRunning,
					map[string]string{"name": "volcano-device-plugin"},
					corev1.ResourceList{corev1.ResourceName("volcano.sh/vgpu-number"): resource.MustParse("1")}, nil),
			},
			want: nil,
		},
		{
			name:     "detects running and pending nvidia and vgpu pods including init containers",
			nodeName: "gpu-node-1",
			pods: []runtime.Object{
				makePod("ai", "vllm-0", "gpu-node-1", corev1.PodRunning, nil, corev1.ResourceList{
					corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
				}, nil),
				makePod("default", "vgpu-pod", "gpu-node-1", corev1.PodPending, nil, corev1.ResourceList{
					corev1.ResourceName("volcano.sh/vgpu-memory"): resource.MustParse("4096"),
				}, nil),
				makePod("batch", "init-gpu", "gpu-node-1", corev1.PodRunning, nil, nil, corev1.ResourceList{
					corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
				}),
			},
			want: []string{"ai/vllm-0", "batch/init-gpu", "default/vgpu-pod"},
		},
		{
			name:     "detects nvidia MIG slice pods and rejects spoofed plugin labels in user namespaces",
			nodeName: "gpu-node-1",
			pods: []runtime.Object{
				makePod("default", "mig-job", "gpu-node-1", corev1.PodRunning, nil, corev1.ResourceList{
					corev1.ResourceName("nvidia.com/mig-1g.5gb"): resource.MustParse("1"),
				}, nil),
				makePod("default", "spoofed-plugin-label", "gpu-node-1", corev1.PodRunning,
					map[string]string{"name": "nvidia-device-plugin-ds"},
					corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}, nil),
			},
			want: []string{"default/mig-job", "default/spoofed-plugin-label"},
		},
		{
			name:     "detects gpu requested in requests even if limits empty",
			nodeName: "gpu-node-1",
			pods: []runtime.Object{
				&corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Namespace: "ml", Name: "req-only"},
					Spec: corev1.PodSpec{
						NodeName: "gpu-node-1",
						Containers: []corev1.Container{
							{
								Name: "worker",
								Resources: corev1.ResourceRequirements{
									Requests: corev1.ResourceList{
										corev1.ResourceName("volcano.sh/vgpu-number"): resource.MustParse("1"),
									},
								},
							},
						},
					},
					Status: corev1.PodStatus{Phase: corev1.PodRunning},
				},
			},
			want: []string{"ml/req-only"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := fake.NewSimpleClientset(tc.pods...)
			checker := NewKubeOccupancyChecker(client)
			got, err := checker.FindOccupyingPods(ctx, tc.nodeName)
			if err != nil {
				t.Fatalf("FindOccupyingPods() unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("FindOccupyingPods() = %v, want %v", got, tc.want)
			}
		})
	}
}
