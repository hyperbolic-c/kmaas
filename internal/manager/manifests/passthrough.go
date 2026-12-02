package manifests

import (
	"reflect"
	"sort"

	"github.com/sangfor/maas/pkg/api"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

const (
	DefaultPluginNamespace = "kube-system"

	PassthroughDaemonSetName = "nvidia-device-plugin-daemonset"
	PassthroughPodLabelKey   = "name"
	PassthroughPodLabelValue = "nvidia-device-plugin-ds"
)

var excludedPassthroughModes = []string{
	string(api.GPUModeSwitching),
	string(api.GPUModeVGPU),
}

// EnsureExcludeVGPUNodesAffinity mutates ds in place so that every NodeSelectorTerm
// excludes nodes labeled with maas.sangfor.com/gpu-mode in [switching, vgpu].
// It preserves existing affinity terms and returns true only if ds was modified.
func EnsureExcludeVGPUNodesAffinity(ds *appsv1.DaemonSet) bool {
	if ds == nil {
		return false
	}

	spec := &ds.Spec.Template.Spec
	if spec.Affinity == nil {
		spec.Affinity = &corev1.Affinity{}
	}
	if spec.Affinity.NodeAffinity == nil {
		spec.Affinity.NodeAffinity = &corev1.NodeAffinity{}
	}
	if spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = &corev1.NodeSelector{}
	}

	selector := spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	wantReq := corev1.NodeSelectorRequirement{
		Key:      api.NodeGPUModeLabel,
		Operator: corev1.NodeSelectorOpNotIn,
		Values:   append([]string(nil), excludedPassthroughModes...),
	}

	if len(selector.NodeSelectorTerms) == 0 {
		selector.NodeSelectorTerms = []corev1.NodeSelectorTerm{
			{MatchExpressions: []corev1.NodeSelectorRequirement{wantReq}},
		}
		return true
	}

	changed := false
	for i := range selector.NodeSelectorTerms {
		term := &selector.NodeSelectorTerms[i]
		found := false
		for j := range term.MatchExpressions {
			expr := &term.MatchExpressions[j]
			if expr.Key == api.NodeGPUModeLabel && expr.Operator == corev1.NodeSelectorOpNotIn {
				found = true
				merged := mergeUniqueSorted(expr.Values, excludedPassthroughModes)
				if !reflect.DeepEqual(expr.Values, merged) {
					expr.Values = merged
					changed = true
				}
			}
		}
		if !found {
			term.MatchExpressions = append(term.MatchExpressions, wantReq)
			changed = true
		}
	}

	return changed
}

func mergeUniqueSorted(existing, required []string) []string {
	set := make(map[string]struct{}, len(existing)+len(required))
	for _, v := range existing {
		set[v] = struct{}{}
	}
	for _, v := range required {
		set[v] = struct{}{}
	}
	out := make([]string, 0, len(set))
	for v := range set {
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}
