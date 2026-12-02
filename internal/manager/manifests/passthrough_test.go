package manifests

import (
	"testing"

	"github.com/sangfor/maas/pkg/api"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestEnsureExcludeVGPUNodesAffinity(t *testing.T) {
	t.Run("adds nodeAffinity when affinity is nil and is idempotent", func(t *testing.T) {
		ds := &appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      PassthroughDaemonSetName,
				Namespace: DefaultPluginNamespace,
			},
		}

		changed := EnsureExcludeVGPUNodesAffinity(ds)
		if !changed {
			t.Fatalf("expected changed=true on first call")
		}

		req := ds.Spec.Template.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
		if req == nil || len(req.NodeSelectorTerms) != 1 {
			t.Fatalf("expected 1 nodeSelectorTerm, got %+v", req)
		}
		exprs := req.NodeSelectorTerms[0].MatchExpressions
		if len(exprs) != 1 {
			t.Fatalf("expected 1 matchExpression, got %+v", exprs)
		}
		if exprs[0].Key != api.NodeGPUModeLabel || exprs[0].Operator != corev1.NodeSelectorOpNotIn {
			t.Fatalf("unexpected matchExpression: %+v", exprs[0])
		}
		if len(exprs[0].Values) != 2 || exprs[0].Values[0] != string(api.GPUModeSwitching) || exprs[0].Values[1] != string(api.GPUModeVGPU) {
			t.Fatalf("unexpected excluded values: %+v", exprs[0].Values)
		}

		// Second call must be a no-op.
		if EnsureExcludeVGPUNodesAffinity(ds) {
			t.Fatalf("expected changed=false on second idempotent call")
		}
		if len(ds.Spec.Template.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions) != 1 {
			t.Fatalf("expected no duplicate matchExpressions")
		}
	})

	t.Run("preserves existing nodeSelectorTerms and updates partial exclusion", func(t *testing.T) {
		ds := &appsv1.DaemonSet{
			Spec: appsv1.DaemonSetSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Affinity: &corev1.Affinity{
							NodeAffinity: &corev1.NodeAffinity{
								RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
									NodeSelectorTerms: []corev1.NodeSelectorTerm{
										{
											MatchExpressions: []corev1.NodeSelectorRequirement{
												{
													Key:      "gpu-pool",
													Operator: corev1.NodeSelectorOpIn,
													Values:   []string{"a100"},
												},
											},
										},
										{
											MatchExpressions: []corev1.NodeSelectorRequirement{
												{
													Key:      api.NodeGPUModeLabel,
													Operator: corev1.NodeSelectorOpNotIn,
													Values:   []string{string(api.GPUModeVGPU)},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		}

		if !EnsureExcludeVGPUNodesAffinity(ds) {
			t.Fatalf("expected changed=true")
		}

		terms := ds.Spec.Template.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
		if len(terms) != 2 {
			t.Fatalf("expected 2 terms preserved, got %d", len(terms))
		}
		if len(terms[0].MatchExpressions) != 2 || terms[0].MatchExpressions[0].Key != "gpu-pool" {
			t.Fatalf("expected existing expression preserved in term 0, got %+v", terms[0].MatchExpressions)
		}
		if len(terms[1].MatchExpressions) != 1 || len(terms[1].MatchExpressions[0].Values) != 2 {
			t.Fatalf("expected term 1 exclusion updated to both switching and vgpu, got %+v", terms[1].MatchExpressions)
		}
		if EnsureExcludeVGPUNodesAffinity(ds) {
			t.Fatalf("expected second call to be idempotent")
		}
	})
}
