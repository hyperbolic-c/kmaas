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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// BuildComponentServiceAccount builds a minimal ServiceAccount for a device stack component.
func BuildComponentServiceAccount(profileName string, comp ComponentSpec, fallbackNamespace string) *corev1.ServiceAccount {
	ns := comp.EffectiveNamespace(fallbackNamespace)
	if comp.Template == TemplateNvidiaPassthrough {
		return manifests.BuildPassthroughServiceAccount(ns)
	}
	automount := false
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

// BuildComponentDaemonSet renders a Kubernetes DaemonSet for a profile component.
// Every rendered DaemonSet is scoped to nodes labeled with maas.sangfor.com/profile-<profileName>=true.
func BuildComponentDaemonSet(profileName string, comp ComponentSpec, fallbackNamespace string) *appsv1.DaemonSet {
	ns := comp.EffectiveNamespace(fallbackNamespace)
	profileNodeSelector := map[string]string{
		api.ProfileLabelKey(profileName): "true",
	}
	specHash := componentSpecHash(profileName, comp)

	if comp.Template == TemplateNvidiaPassthrough {
		ds := manifests.BuildPassthroughDaemonSet(manifests.PassthroughOptions{
			Namespace:        ns,
			DaemonSetName:    comp.EffectiveResourceName(),
			Image:            comp.Image,
			RuntimeClassName: comp.RuntimeClassName,
			NodeSelector:     profileNodeSelector,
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

	podLabels := comp.EffectivePodLabels()
	podLabels[LabelDeviceStackProfile] = profileName
	podLabels[LabelDeviceStackComponent] = comp.Name

	selectorLabels := comp.EffectivePodLabels()

	var envVars []corev1.EnvVar
	if len(comp.Env) > 0 {
		keys := make([]string, 0, len(comp.Env))
		for k := range comp.Env {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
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

	automount := false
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

// SyncManagedDaemonSet updates a MaaS-managed DaemonSet when the desired component spec changes,
// preserving existing label selectors (immutable in K8s) and existing vGPU exclusion affinities.
func SyncManagedDaemonSet(existing, desired *appsv1.DaemonSet) bool {
	if existing == nil || desired == nil || !manifests.IsManagedByMaas(existing) {
		return false
	}
	wantHash := desired.Spec.Template.Annotations[AnnotationComponentConfigHash]
	curHash := ""
	if existing.Spec.Template.Annotations != nil {
		curHash = existing.Spec.Template.Annotations[AnnotationComponentConfigHash]
	}

	changed := false
	if curHash != wantHash || !reflect.DeepEqual(existing.Spec.Template.Spec.Containers, desired.Spec.Template.Spec.Containers) ||
		!reflect.DeepEqual(existing.Spec.Template.Spec.Volumes, desired.Spec.Template.Spec.Volumes) ||
		!reflect.DeepEqual(existing.Spec.Template.Spec.NodeSelector, desired.Spec.Template.Spec.NodeSelector) ||
		!reflect.DeepEqual(existing.Spec.Template.Spec.RuntimeClassName, desired.Spec.Template.Spec.RuntimeClassName) ||
		!reflect.DeepEqual(existing.Spec.Template.Spec.Tolerations, desired.Spec.Template.Spec.Tolerations) {
		existing.Spec.Template.Spec.Containers = desired.Spec.Template.Spec.Containers
		existing.Spec.Template.Spec.Volumes = desired.Spec.Template.Spec.Volumes
		existing.Spec.Template.Spec.NodeSelector = desired.Spec.Template.Spec.NodeSelector
		existing.Spec.Template.Spec.RuntimeClassName = desired.Spec.Template.Spec.RuntimeClassName
		existing.Spec.Template.Spec.Tolerations = desired.Spec.Template.Spec.Tolerations
		if existing.Spec.Template.Annotations == nil {
			existing.Spec.Template.Annotations = map[string]string{}
		}
		existing.Spec.Template.Annotations[AnnotationComponentConfigHash] = wantHash
		changed = true
	}

	if desired.Spec.Template.Spec.Affinity != nil && existing.Name == manifests.PassthroughDaemonSetName {
		if manifests.EnsureExcludeVGPUNodesAffinity(existing) {
			changed = true
		}
	}
	return changed
}

func componentSpecHash(profileName string, comp ComponentSpec) string {
	raw, _ := json.Marshal(struct {
		Profile   string        `json:"profile"`
		Component ComponentSpec `json:"component"`
	}{Profile: profileName, Component: comp})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:8])
}
