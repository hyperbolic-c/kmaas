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

func TestBuildPassthroughManifests(t *testing.T) {
	t.Run("builds minimal ServiceAccount with defaults", func(t *testing.T) {
		sa := BuildPassthroughServiceAccount("")
		if sa.Name != PassthroughServiceAccountName || sa.Namespace != DefaultPluginNamespace {
			t.Fatalf("unexpected SA meta: %s/%s", sa.Namespace, sa.Name)
		}
		if !IsManagedByMaas(sa) {
			t.Fatalf("expected SA to be marked managed-by maas-manager")
		}
		if sa.AutomountServiceAccountToken == nil || *sa.AutomountServiceAccountToken {
			t.Fatalf("expected AutomountServiceAccountToken=false on SA")
		}
	})

	t.Run("builds default passthrough DaemonSet with vGPU exclusion and fail-on-init-error=false", func(t *testing.T) {
		ds := BuildPassthroughDaemonSet(PassthroughOptions{})
		if ds.Name != PassthroughDaemonSetName || ds.Namespace != DefaultPluginNamespace {
			t.Fatalf("unexpected DS meta: %s/%s", ds.Namespace, ds.Name)
		}
		if !IsManagedByMaas(ds) {
			t.Fatalf("expected DS to be marked managed-by maas-manager")
		}
		if ds.Spec.Selector.MatchLabels[PassthroughPodLabelKey] != PassthroughPodLabelValue {
			t.Fatalf("unexpected selector: %+v", ds.Spec.Selector.MatchLabels)
		}
		podSpec := ds.Spec.Template.Spec
		if podSpec.ServiceAccountName != PassthroughServiceAccountName {
			t.Fatalf("expected SA %q, got %q", PassthroughServiceAccountName, podSpec.ServiceAccountName)
		}
		if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken {
			t.Fatalf("expected AutomountServiceAccountToken=false on pod template")
		}
		if podSpec.PriorityClassName != "system-node-critical" {
			t.Fatalf("unexpected PriorityClassName: %q", podSpec.PriorityClassName)
		}
		if podSpec.RuntimeClassName != nil {
			t.Fatalf("expected nil RuntimeClassName by default, got %q", *podSpec.RuntimeClassName)
		}
		if len(podSpec.NodeSelector) != 0 {
			t.Fatalf("expected empty NodeSelector by default, got %+v", podSpec.NodeSelector)
		}
		if len(podSpec.Containers) != 1 {
			t.Fatalf("expected 1 container, got %d", len(podSpec.Containers))
		}
		ctr := podSpec.Containers[0]
		if ctr.Name != PassthroughContainerName || ctr.Image != DefaultPassthroughImage {
			t.Fatalf("unexpected container: name=%q image=%q", ctr.Name, ctr.Image)
		}
		if len(ctr.Env) != 1 || ctr.Env[0].Name != "FAIL_ON_INIT_ERROR" || ctr.Env[0].Value != "false" {
			t.Fatalf("expected FAIL_ON_INIT_ERROR=false, got %+v", ctr.Env)
		}
		if ctr.SecurityContext == nil || ctr.SecurityContext.AllowPrivilegeEscalation == nil || *ctr.SecurityContext.AllowPrivilegeEscalation {
			t.Fatalf("expected AllowPrivilegeEscalation=false")
		}
		// Affinity exclusion must already be present (so EnsureExcludeVGPUNodesAffinity is a no-op).
		if EnsureExcludeVGPUNodesAffinity(ds) {
			t.Fatalf("expected built passthrough DS to already include vGPU exclusion affinity")
		}
	})

	t.Run("honors custom image, runtimeClass, nodeSelector, and failOnInitError", func(t *testing.T) {
		failTrue := true
		sel := map[string]string{"nvidia.com/gpu.present": "true"}
		ds := BuildPassthroughDaemonSet(PassthroughOptions{
			Namespace:        "gpu-system",
			Image:            "registry.internal/nvidia/k8s-device-plugin:v0.17.1",
			RuntimeClassName: "nvidia",
			NodeSelector:     sel,
			FailOnInitError:  &failTrue,
		})
		// Mutate caller map to verify defensive copy.
		sel["extra"] = "mutated"

		if ds.Namespace != "gpu-system" {
			t.Fatalf("expected namespace gpu-system, got %q", ds.Namespace)
		}
		if ds.Spec.Template.Spec.Containers[0].Image != "registry.internal/nvidia/k8s-device-plugin:v0.17.1" {
			t.Fatalf("unexpected custom image: %q", ds.Spec.Template.Spec.Containers[0].Image)
		}
		if ds.Spec.Template.Spec.RuntimeClassName == nil || *ds.Spec.Template.Spec.RuntimeClassName != "nvidia" {
			t.Fatalf("expected RuntimeClassName=nvidia, got %v", ds.Spec.Template.Spec.RuntimeClassName)
		}
		if len(ds.Spec.Template.Spec.NodeSelector) != 1 || ds.Spec.Template.Spec.NodeSelector["nvidia.com/gpu.present"] != "true" {
			t.Fatalf("unexpected NodeSelector: %+v", ds.Spec.Template.Spec.NodeSelector)
		}
		if ds.Spec.Template.Spec.Containers[0].Env[0].Value != "true" {
			t.Fatalf("expected FAIL_ON_INIT_ERROR=true, got %+v", ds.Spec.Template.Spec.Containers[0].Env)
		}
	})

	t.Run("IsManagedByMaas returns false for nil or unmanaged object", func(t *testing.T) {
		if IsManagedByMaas(nil) {
			t.Fatalf("expected false for nil")
		}
		if IsManagedByMaas(&appsv1.DaemonSet{}) {
			t.Fatalf("expected false for unlabeled DS")
		}
	})
}
