package devicestack

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"reflect"
	"sort"
	"strings"

	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// BuildComponentServiceAccount builds a minimal ServiceAccount for a device stack component.
func BuildComponentServiceAccount(profileName string, comp ComponentSpec, fallbackNamespace string) *corev1.ServiceAccount {
	ns := comp.EffectiveNamespace(fallbackNamespace)
	if comp.Template == TemplateNvidiaPassthrough {
		return manifests.BuildPassthroughServiceAccount(ns)
	}
	automount := comp.AutomountServiceAccountToken
	return &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      comp.EffectiveServiceAccountName(),
			Namespace: ns,
			Labels: map[string]string{
				manifests.LabelManagedBy:  manifests.ManagedByMaasManager,
				LabelDeviceStackProfile:   profileName,
				LabelDeviceStackComponent: comp.Name,
			},
		},
		AutomountServiceAccountToken: &automount,
	}
}

// BuildComponentClusterRole builds a minimal ClusterRole for device plugins that require
// Kubernetes API access (e.g. Huawei Ascend device plugin v6.0.0), using a strict subset of
// maas-manager's ClusterRole permissions so reconciliation never triggers RBAC escalation errors.
func BuildComponentClusterRole(profileName string, comp ComponentSpec) *rbacv1.ClusterRole {
	return &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{
			Name: comp.EffectiveServiceAccountName(),
			Labels: map[string]string{
				manifests.LabelManagedBy:  manifests.ManagedByMaasManager,
				LabelDeviceStackProfile:   profileName,
				LabelDeviceStackComponent: comp.Name,
			},
		},
		Rules: []rbacv1.PolicyRule{
			{
				APIGroups: []string{""},
				Resources: []string{"nodes"},
				Verbs:     []string{"get", "list", "watch", "update", "patch"},
			},
			{
				APIGroups: []string{""},
				Resources: []string{"nodes/status"},
				Verbs:     []string{"patch"},
			},
			{
				APIGroups: []string{""},
				Resources: []string{"pods"},
				Verbs:     []string{"get", "list", "watch"},
			},
		},
	}
}

// BuildComponentClusterRoleBinding binds the component ServiceAccount to its minimal ClusterRole.
func BuildComponentClusterRoleBinding(profileName string, comp ComponentSpec, fallbackNamespace string) *rbacv1.ClusterRoleBinding {
	ns := comp.EffectiveNamespace(fallbackNamespace)
	saName := comp.EffectiveServiceAccountName()
	return &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name: saName,
			Labels: map[string]string{
				manifests.LabelManagedBy:  manifests.ManagedByMaasManager,
				LabelDeviceStackProfile:   profileName,
				LabelDeviceStackComponent: comp.Name,
			},
		},
		Subjects: []rbacv1.Subject{
			{
				Kind:      "ServiceAccount",
				Name:      saName,
				Namespace: ns,
			},
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     saName,
		},
	}
}

var excludedModesForPassthrough = []string{
	string(api.GPUModeSwitching),
	string(api.GPUModeVGPU),
	string(api.GPUModeVNPU),
}

// BuildProfileComponentDaemonSet renders a Kubernetes DaemonSet for a profile component
// with automatic device-mode scheduling guards so passthrough and virtualized plugins
// (e.g., Ascend passthrough vs vNPU) coexist cleanly without fighting each other.
func BuildProfileComponentDaemonSet(
	profile DeviceProfileSpec,
	comp ComponentSpec,
	fallbackNamespace string,
	passthroughNodeSelector map[string]string,
	passthroughFailOnInitErr bool,
) *appsv1.DaemonSet {
	ds := BuildComponentDaemonSet(profile.Name, comp, fallbackNamespace, passthroughNodeSelector, passthroughFailOnInitErr)
	if comp.Template == TemplateNvidiaPassthrough {
		return ds
	}
	modeLabelKey := profile.Match.EffectiveModeLabelKey()
	profMode := profile.Match.EffectiveMode()
	if profMode == api.GPUModePassthrough {
		manifests.EnsureExcludeDeviceModesAffinity(ds, modeLabelKey, excludedModesForPassthrough)
	} else {
		if ds.Spec.Template.Spec.NodeSelector == nil {
			ds.Spec.Template.Spec.NodeSelector = map[string]string{}
		}
		ds.Spec.Template.Spec.NodeSelector[modeLabelKey] = string(profMode)
	}
	return ds
}

// BuildComponentDaemonSet renders a Kubernetes DaemonSet for a profile component.
// Non-NVIDIA components are scoped to maas.sangfor.com/profile-<profileName>=true.
// Canonical NVIDIA passthrough DaemonSet keeps cluster-wide scheduling (never narrowing
// NodeSelector to a single profile) so unreported or ARM NVIDIA nodes are never evicted.
func BuildComponentDaemonSet(
	profileName string,
	comp ComponentSpec,
	fallbackNamespace string,
	passthroughNodeSelector map[string]string,
	passthroughFailOnInitErr bool,
) *appsv1.DaemonSet {
	ns := comp.EffectiveNamespace(fallbackNamespace)
	specHash := ComponentSpecHash(profileName, comp)

	if comp.Template == TemplateNvidiaPassthrough {
		failInit := passthroughFailOnInitErr
		ds := manifests.BuildPassthroughDaemonSet(manifests.PassthroughOptions{
			Namespace:        ns,
			DaemonSetName:    comp.EffectiveResourceName(),
			Image:            comp.Image,
			RuntimeClassName: comp.RuntimeClassName,
			NodeSelector:     passthroughNodeSelector,
			FailOnInitError:  &failInit,
		})
		if ds.Labels == nil {
			ds.Labels = map[string]string{}
		}
		ds.Labels[LabelDeviceStackProfile] = profileName
		ds.Labels[LabelDeviceStackComponent] = comp.Name
		if ds.Spec.Template.Annotations == nil {
			ds.Spec.Template.Annotations = map[string]string{}
		}
		ds.Spec.Template.Annotations[AnnotationComponentConfigHash] = specHash
		return ds
	}

	profileNodeSelector := map[string]string{
		api.ProfileLabelKey(profileName): "true",
	}

	selectorLabels := comp.StablePodSelector()
	podLabels := make(map[string]string, len(selectorLabels)+len(comp.PodLabels)+2)
	for k, v := range comp.PodLabels {
		podLabels[k] = v
	}
	for k, v := range selectorLabels {
		podLabels[k] = v
	}
	podLabels[LabelDeviceStackProfile] = profileName
	podLabels[LabelDeviceStackComponent] = comp.Name

	var envVars []corev1.EnvVar
	if len(comp.Env) > 0 {
		keys := make([]string, 0, len(comp.Env))
		for k := range comp.Env {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if k == "NODE_NAME" && comp.Env[k] == "" {
				envVars = append(envVars, corev1.EnvVar{
					Name: "NODE_NAME",
					ValueFrom: &corev1.EnvVarSource{
						FieldRef: &corev1.ObjectFieldSelector{FieldPath: "spec.nodeName"},
					},
				})
				continue
			}
			envVars = append(envVars, corev1.EnvVar{Name: k, Value: comp.Env[k]})
		}
	}

	var mounts []corev1.VolumeMount
	var volumes []corev1.Volume
	for _, hp := range comp.HostPaths {
		mounts = append(mounts, corev1.VolumeMount{
			Name:      hp.Name,
			MountPath: hp.MountPath,
			ReadOnly:  hp.ReadOnly,
		})
		var hpType *corev1.HostPathType
		if strings.TrimSpace(hp.Type) != "" {
			t := corev1.HostPathType(hp.Type)
			hpType = &t
		}
		volumes = append(volumes, corev1.Volume{
			Name: hp.Name,
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: hp.HostPath,
					Type: hpType,
				},
			},
		})
	}

	var tolerations []corev1.Toleration
	if len(comp.Tolerations) > 0 {
		for _, t := range comp.Tolerations {
			op := corev1.TolerationOperator(t.Operator)
			if op == "" {
				op = corev1.TolerationOpExists
			}
			tolerations = append(tolerations, corev1.Toleration{
				Key:      t.Key,
				Operator: op,
				Value:    t.Value,
				Effect:   corev1.TaintEffect(t.Effect),
			})
		}
	} else {
		tolerations = []corev1.Toleration{
			{Key: "CriticalAddonsOnly", Operator: corev1.TolerationOpExists},
		}
	}

	secCtx := &corev1.SecurityContext{}
	if comp.Privileged {
		priv := true
		secCtx.Privileged = &priv
	} else {
		allowEsc := false
		secCtx.AllowPrivilegeEscalation = &allowEsc
		secCtx.Capabilities = &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}
	}

	priorityClass := strings.TrimSpace(comp.PriorityClassName)
	if priorityClass == "" {
		priorityClass = "system-node-critical"
	}

	var rcName *string
	if v := strings.TrimSpace(comp.RuntimeClassName); v != "" {
		rcName = &v
	}

	automount := comp.AutomountServiceAccountToken
	maxUnavailable := intstr.FromInt32(1)

	return &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      comp.EffectiveResourceName(),
			Namespace: ns,
			Labels: map[string]string{
				manifests.LabelManagedBy:  manifests.ManagedByMaasManager,
				LabelDeviceStackProfile:   profileName,
				LabelDeviceStackComponent: comp.Name,
			},
		},
		Spec: appsv1.DaemonSetSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: selectorLabels,
			},
			UpdateStrategy: appsv1.DaemonSetUpdateStrategy{
				Type: appsv1.RollingUpdateDaemonSetStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDaemonSet{
					MaxUnavailable: &maxUnavailable,
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabels,
					Annotations: map[string]string{
						AnnotationComponentConfigHash: specHash,
					},
				},
				Spec: corev1.PodSpec{
					NodeSelector:                 profileNodeSelector,
					RuntimeClassName:             rcName,
					PriorityClassName:            priorityClass,
					ServiceAccountName:           comp.EffectiveServiceAccountName(),
					AutomountServiceAccountToken: &automount,
					Tolerations:                  tolerations,
					Containers: []corev1.Container{
						{
							Name:            comp.Name,
							Image:           comp.Image,
							Command:         append([]string(nil), comp.Command...),
							Args:            append([]string(nil), comp.Args...),
							Env:             envVars,
							SecurityContext: secCtx,
							VolumeMounts:    mounts,
						},
					},
					Volumes: volumes,
				},
			},
		},
	}
}

// SyncManagedDaemonSet updates a MaaS-managed non-NVIDIA device-stack DaemonSet only when
// the component config hash or owned top-level scheduling/identity fields actually change,
// avoiding update churn from API-server-defaulted container fields (M3) while syncing
// mutable PodLabels, ServiceAccountName, PriorityClassName, and AutomountServiceAccountToken (M1).
func SyncManagedDaemonSet(existing, desired *appsv1.DaemonSet) bool {
	if existing == nil || desired == nil || !manifests.IsManagedByMaas(existing) {
		return false
	}
	wantHash := desired.Spec.Template.Annotations[AnnotationComponentConfigHash]
	curHash := ""
	if existing.Spec.Template.Annotations != nil {
		curHash = existing.Spec.Template.Annotations[AnnotationComponentConfigHash]
	}

	if curHash == wantHash &&
		reflect.DeepEqual(existing.Spec.Template.Spec.NodeSelector, desired.Spec.Template.Spec.NodeSelector) &&
		existing.Spec.Template.Spec.ServiceAccountName == desired.Spec.Template.Spec.ServiceAccountName &&
		existing.Spec.Template.Spec.PriorityClassName == desired.Spec.Template.Spec.PriorityClassName &&
		reflect.DeepEqual(existing.Spec.Template.Spec.RuntimeClassName, desired.Spec.Template.Spec.RuntimeClassName) &&
		reflect.DeepEqual(existing.Spec.Template.Spec.AutomountServiceAccountToken, desired.Spec.Template.Spec.AutomountServiceAccountToken) {
		return false
	}

	// Preserve existing immutable selector keys inside template labels, while applying all mutable template labels.
	mergedLabels := make(map[string]string, len(desired.Spec.Template.Labels))
	for k, v := range desired.Spec.Template.Labels {
		mergedLabels[k] = v
	}
	if existing.Spec.Selector != nil {
		for k, v := range existing.Spec.Selector.MatchLabels {
			mergedLabels[k] = v
		}
	}
	existing.Spec.Template.Labels = mergedLabels
	if existing.Spec.Template.Annotations == nil {
		existing.Spec.Template.Annotations = map[string]string{}
	}
	existing.Spec.Template.Annotations[AnnotationComponentConfigHash] = wantHash

	existing.Spec.Template.Spec.Containers = desired.Spec.Template.Spec.Containers
	existing.Spec.Template.Spec.Volumes = desired.Spec.Template.Spec.Volumes
	existing.Spec.Template.Spec.NodeSelector = desired.Spec.Template.Spec.NodeSelector
	existing.Spec.Template.Spec.RuntimeClassName = desired.Spec.Template.Spec.RuntimeClassName
	existing.Spec.Template.Spec.ServiceAccountName = desired.Spec.Template.Spec.ServiceAccountName
	existing.Spec.Template.Spec.PriorityClassName = desired.Spec.Template.Spec.PriorityClassName
	existing.Spec.Template.Spec.AutomountServiceAccountToken = desired.Spec.Template.Spec.AutomountServiceAccountToken
	existing.Spec.Template.Spec.Tolerations = desired.Spec.Template.Spec.Tolerations
	return true
}

// ComponentSpecHash computes a deterministic digest of the profile and component spec.
func ComponentSpecHash(profileName string, comp ComponentSpec) string {
	raw, _ := json.Marshal(struct {
		Profile   string        `json:"profile"`
		Component ComponentSpec `json:"component"`
	}{Profile: profileName, Component: comp})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:8])
}
