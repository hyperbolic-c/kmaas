package manifests

import (
	"reflect"
	"sort"
	"strconv"
	"strings"

	"github.com/sangfor/maas/pkg/api"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

const (
	DefaultPluginNamespace = "kube-system"

	PassthroughDaemonSetName      = "nvidia-device-plugin-daemonset"
	PassthroughServiceAccountName = "nvidia-device-plugin"
	PassthroughContainerName      = "nvidia-device-plugin-ctr"
	PassthroughPodLabelKey        = "name"
	PassthroughPodLabelValue      = "nvidia-device-plugin-ds"
	DefaultPassthroughImage       = "nvcr.io/nvidia/k8s-device-plugin:v0.17.0"

	// PassthroughStateConfigMapName stores cluster-level bootstrap intent (such as
	// delete-daemonset removal and MaaS-managed DaemonSet UID) across manager restarts.
	PassthroughStateConfigMapName = "maas-passthrough-bootstrap-state"
	StateKeyPassthroughDeleted    = "passthroughDeletedBySwitch"
	StateKeyManagedDaemonSetUID   = "managedDaemonSetUID"

	KubeletDevicePluginsPath = "/var/lib/kubelet/device-plugins"

	LabelManagedBy       = "app.kubernetes.io/managed-by"
	ManagedByMaasManager = "maas-manager"
)

// PassthroughOptions customizes the default NVIDIA passthrough device plugin DaemonSet.
type PassthroughOptions struct {
	Namespace        string
	DaemonSetName    string
	PodLabelKey      string
	PodLabelValue    string
	Image            string
	RuntimeClassName string
	NodeSelector     map[string]string
	FailOnInitError  *bool
}

// IsManagedByMaas reports whether the Kubernetes object carries the maas-manager ownership label.
func IsManagedByMaas(obj metav1.Object) bool {
	if obj == nil {
		return false
	}
	lbls := obj.GetLabels()
	return lbls != nil && lbls[LabelManagedBy] == ManagedByMaasManager
}

// PodSpecMountsKubeletDevicePlugins reports whether the PodSpec mounts the kubelet
// device-plugins host directory (or socket path under it).
func PodSpecMountsKubeletDevicePlugins(spec *corev1.PodSpec) bool {
	if spec == nil {
		return false
	}
	for _, v := range spec.Volumes {
		if v.HostPath != nil {
			p := strings.TrimRight(strings.TrimSpace(v.HostPath.Path), "/")
			if p == KubeletDevicePluginsPath || strings.HasPrefix(p, KubeletDevicePluginsPath+"/") {
				return true
			}
		}
	}
	for _, c := range spec.Containers {
		for _, m := range c.VolumeMounts {
			p := strings.TrimRight(strings.TrimSpace(m.MountPath), "/")
			if p == KubeletDevicePluginsPath || strings.HasPrefix(p, KubeletDevicePluginsPath+"/") {
				return true
			}
		}
	}
	return false
}

// IsNvidiaPassthroughDaemonSet reports whether ds appears to be an NVIDIA passthrough
// device plugin DaemonSet (excluding Volcano vGPU and non-NVIDIA vendor plugins),
// requiring kubelet device-plugin mount evidence together with NVIDIA-specific markers.
func IsNvidiaPassthroughDaemonSet(ds *appsv1.DaemonSet, managedLabelKey, managedLabelValue string) bool {
	if ds == nil {
		return false
	}
	if ds.Name == VolcanoDaemonSetName || isNonNvidiaPlugin(ds.Name, ds.Labels, ds.Spec.Template.Labels, ds.Spec.Template.Spec.Containers) {
		return false
	}
	if !PodSpecMountsKubeletDevicePlugins(&ds.Spec.Template.Spec) {
		return false
	}
	return hasNvidiaPluginIdentity(ds.Name, ds.Labels, managedLabelKey, managedLabelValue) ||
		hasNvidiaPluginIdentity("", ds.Spec.Template.Labels, managedLabelKey, managedLabelValue) ||
		hasNvidiaPluginContainer(ds.Spec.Template.Spec.Containers)
}

// IsNvidiaPassthroughPod reports whether pod appears to be a running/non-terminal NVIDIA
// passthrough device plugin Pod, verifying both kubelet device-plugins mount and NVIDIA-specific identity.
func IsNvidiaPassthroughPod(pod *corev1.Pod, managedLabelKey, managedLabelValue string) bool {
	if pod == nil {
		return false
	}
	if isNonNvidiaPlugin(pod.Name, pod.Labels, nil, pod.Spec.Containers) {
		return false
	}
	if !PodSpecMountsKubeletDevicePlugins(&pod.Spec) {
		return false
	}
	return hasNvidiaPluginIdentity("", pod.Labels, managedLabelKey, managedLabelValue) ||
		hasNvidiaPluginContainer(pod.Spec.Containers)
}

func isNonNvidiaPlugin(name string, l1, l2 map[string]string, containers []corev1.Container) bool {
	nonNvidiaTokens := []string{"volcano", "vgpu", "kunlunxin", "hygon", "ascend", "iluvatar", "metax", "cambricon"}
	containsNonNvidia := func(s string) bool {
		ls := strings.ToLower(s)
		for _, tok := range nonNvidiaTokens {
			if strings.Contains(ls, tok) {
				return true
			}
		}
		return false
	}

	if containsNonNvidia(name) {
		return true
	}
	for _, lbls := range []map[string]string{l1, l2} {
		if lbls == nil {
			continue
		}
		if lbls[VolcanoPodLabelKey] == VolcanoPodLabelValue {
			return true
		}
		if profile := lbls["maas.sangfor.com/device-stack-profile"]; profile != "" && !strings.HasSuffix(profile, "-nvidia") {
			return true
		}
	}
	for _, c := range containers {
		if containsNonNvidia(c.Name + " " + c.Image) {
			return true
		}
	}
	return false
}

func hasNvidiaPluginIdentity(name string, lbls map[string]string, managedLabelKey, managedLabelValue string) bool {
	lowerName := strings.ToLower(name)
	if strings.Contains(lowerName, "nvidia-device-plugin") ||
		(strings.Contains(lowerName, "nvidia") && strings.Contains(lowerName, "device-plugin")) {
		return true
	}
	if lbls == nil {
		return false
	}
	if managedLabelKey != "" && managedLabelValue != "" && lbls[managedLabelKey] == managedLabelValue {
		return true
	}
	if lbls[PassthroughPodLabelKey] == PassthroughPodLabelValue {
		return true
	}
	switch lbls["app"] {
	case "nvidia-device-plugin-daemonset", "nvidia-device-plugin":
		return true
	}
	if lbls["app.kubernetes.io/name"] == "nvidia-device-plugin" {
		return true
	}
	return false
}

func hasNvidiaPluginContainer(containers []corev1.Container) bool {
	for _, c := range containers {
		lc := strings.ToLower(c.Name + " " + c.Image)
		if strings.Contains(lc, "nvidia-device-plugin") ||
			(strings.Contains(lc, "nvidia") && strings.Contains(lc, "k8s-device-plugin")) {
			return true
		}
	}
	return false
}

// BuildPassthroughServiceAccount constructs a minimal, least-privilege ServiceAccount
// for the default NVIDIA passthrough device plugin DaemonSet.
func BuildPassthroughServiceAccount(namespace string) *corev1.ServiceAccount {
	if strings.TrimSpace(namespace) == "" {
		namespace = DefaultPluginNamespace
	}
	automount := false
	return &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      PassthroughServiceAccountName,
			Namespace: namespace,
			Labels: map[string]string{
				LabelManagedBy:                ManagedByMaasManager,
				"app.kubernetes.io/component": "nvidia-device-plugin",
			},
		},
		AutomountServiceAccountToken: &automount,
	}
}

// BuildPassthroughDaemonSet constructs the default NVIDIA passthrough device plugin DaemonSet.
// It sets FAIL_ON_INIT_ERROR=false by default so CPU-only nodes stay healthy, and attaches
// the vGPU/switching nodeAffinity exclusion so future node switches work seamlessly.
func BuildPassthroughDaemonSet(opts PassthroughOptions) *appsv1.DaemonSet {
	ns := strings.TrimSpace(opts.Namespace)
	if ns == "" {
		ns = DefaultPluginNamespace
	}
	dsName := strings.TrimSpace(opts.DaemonSetName)
	if dsName == "" {
		dsName = PassthroughDaemonSetName
	}
	labelKey := strings.TrimSpace(opts.PodLabelKey)
	if labelKey == "" {
		labelKey = PassthroughPodLabelKey
	}
	labelVal := strings.TrimSpace(opts.PodLabelValue)
	if labelVal == "" {
		labelVal = PassthroughPodLabelValue
	}
	image := strings.TrimSpace(opts.Image)
	if image == "" {
		image = DefaultPassthroughImage
	}

	var rcName *string
	if v := strings.TrimSpace(opts.RuntimeClassName); v != "" {
		rcName = &v
	}

	var nodeSelector map[string]string
	if len(opts.NodeSelector) > 0 {
		nodeSelector = make(map[string]string, len(opts.NodeSelector))
		for k, v := range opts.NodeSelector {
			nodeSelector[k] = v
		}
	}

	failOnInitErr := false
	if opts.FailOnInitError != nil {
		failOnInitErr = *opts.FailOnInitError
	}

	allowPrivilegeEscalation := false
	automount := false
	hostPathDir := corev1.HostPathDirectory
	maxUnavailable := intstr.FromInt32(1)

	ds := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      dsName,
			Namespace: ns,
			Labels: map[string]string{
				LabelManagedBy:                ManagedByMaasManager,
				"app.kubernetes.io/component": "nvidia-device-plugin",
			},
		},
		Spec: appsv1.DaemonSetSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					labelKey: labelVal,
				},
			},
			UpdateStrategy: appsv1.DaemonSetUpdateStrategy{
				Type: appsv1.RollingUpdateDaemonSetStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDaemonSet{
					MaxUnavailable: &maxUnavailable,
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						labelKey: labelVal,
					},
				},
				Spec: corev1.PodSpec{
					NodeSelector:                 nodeSelector,
					RuntimeClassName:             rcName,
					PriorityClassName:            "system-node-critical",
					ServiceAccountName:           PassthroughServiceAccountName,
					AutomountServiceAccountToken: &automount,
					Tolerations: []corev1.Toleration{
						{Key: "CriticalAddonsOnly", Operator: corev1.TolerationOpExists},
						{Key: "nvidia.com/gpu", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
					},
					Containers: []corev1.Container{
						{
							Name:  PassthroughContainerName,
							Image: image,
							Env: []corev1.EnvVar{
								{Name: "FAIL_ON_INIT_ERROR", Value: strconv.FormatBool(failOnInitErr)},
							},
							SecurityContext: &corev1.SecurityContext{
								AllowPrivilegeEscalation: &allowPrivilegeEscalation,
								Capabilities: &corev1.Capabilities{
									Drop: []corev1.Capability{"ALL"},
								},
							},
							VolumeMounts: []corev1.VolumeMount{
								{Name: "device-plugin", MountPath: "/var/lib/kubelet/device-plugins"},
							},
						},
					},
					Volumes: []corev1.Volume{
						{
							Name: "device-plugin",
							VolumeSource: corev1.VolumeSource{
								HostPath: &corev1.HostPathVolumeSource{
									Path: "/var/lib/kubelet/device-plugins",
									Type: &hostPathDir,
								},
							},
						},
					},
				},
			},
		},
	}

	EnsureExcludeVGPUNodesAffinity(ds)
	return ds
}

var excludedPassthroughModes = []string{
	string(api.GPUModeSwitching),
	string(api.GPUModeVGPU),
}

// EnsureExcludeVGPUNodesAffinity mutates ds in place so that every NodeSelectorTerm
// excludes nodes labeled with maas.sangfor.com/gpu-mode in [switching, vgpu].
// It preserves existing affinity terms and returns true only if ds was modified.
func EnsureExcludeVGPUNodesAffinity(ds *appsv1.DaemonSet) bool {
	return EnsureExcludeDeviceModesAffinity(ds, api.NodeGPUModeLabel, excludedPassthroughModes)
}

// EnsureExcludeDeviceModesAffinity mutates ds in place so that every NodeSelectorTerm
// excludes nodes whose modeLabelKey is in excludedModes (e.g., [switching, vgpu, vnpu]).
// Existing NodeAffinity terms are preserved; returns true only if ds was modified.
func EnsureExcludeDeviceModesAffinity(ds *appsv1.DaemonSet, modeLabelKey string, excludedModes []string) bool {
	if ds == nil || strings.TrimSpace(modeLabelKey) == "" || len(excludedModes) == 0 {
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
		Key:      modeLabelKey,
		Operator: corev1.NodeSelectorOpNotIn,
		Values:   mergeUniqueSorted(nil, excludedModes),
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
			if expr.Key == modeLabelKey && expr.Operator == corev1.NodeSelectorOpNotIn {
				found = true
				merged := mergeUniqueSorted(expr.Values, excludedModes)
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
