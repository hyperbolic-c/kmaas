package manifests

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	"github.com/sangfor/maas/pkg/api"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

const (
	VolcanoDaemonSetName          = "volcano-device-plugin"
	VolcanoPodLabelKey            = "name"
	VolcanoPodLabelValue          = "volcano-device-plugin"
	VolcanoDeviceConfigMapName    = "volcano-vgpu-device-config"
	VolcanoNodeConfigMapName      = "volcano-vgpu-node-config"
	VolcanoServiceAccountName     = "volcano-device-plugin"
	VolcanoClusterRoleName        = "volcano-device-plugin"
	VolcanoClusterRoleBindingName = "volcano-device-plugin"
	DefaultVolcanoImage           = "docker.io/projecthami/volcano-vgpu-device-plugin:v1.12.0"

	// AnnotationDeviceConfigHash records the SHA-256 digest of volcano-vgpu-device-config
	// on the DaemonSet pod template so config updates trigger a controlled rollout.
	AnnotationDeviceConfigHash = "maas.sangfor.com/device-config-hash"

	// AtomicLibInstallCommand copies libvgpu libraries to a same-filesystem temp file and
	// atomically renames them into place (mv -f). Running vLLM containers keep using the
	// old unlinked inode safely in memory without SIGBUS while new containers load the new library.
	AtomicLibInstallCommand = `for f in /k8s-vgpu/lib/nvidia/*; do [ -f "$f" ] || continue; b=$(basename "$f"); cp "$f" "/usr/local/vgpu/.${b}.tmp.$$" && mv -f "/usr/local/vgpu/.${b}.tmp.$$" "/usr/local/vgpu/${b}"; done`
)

var excludedVolcanoModes = []string{
	string(api.GPUModePassthrough),
	string(api.GPUModeSwitching),
}

// VolcanoNodeConfigFile mirrors config.json in volcano-vgpu-node-config.
type VolcanoNodeConfigFile struct {
	NodeConfig []VolcanoNodeConfigEntry `json:"nodeconfig"`
}

// VolcanoNodeConfigEntry describes per-node vGPU tuning parameters for volcano-vgpu-device-plugin.
type VolcanoNodeConfigEntry struct {
	Name                string               `json:"name"`
	OperatingMode       string               `json:"operatingmode"`
	DeviceMemoryScaling float64              `json:"devicememoryscaling"`
	DeviceCoreScaling   float64              `json:"devicecorescaling,omitempty"`
	DeviceSplitCount    int                  `json:"devicesplitcount"`
	MIGStrategy         string               `json:"migstrategy"`
	FilterDevices       VolcanoFilterDevices `json:"filterdevices"`
}

// VolcanoFilterDevices holds optional excluded device UUIDs or indexes.
type VolcanoFilterDevices struct {
	UUID  []string `json:"uuid"`
	Index []int    `json:"index"`
}

const defaultVolcanoDeviceConfigYAML = `nvidia:
  resourceCountName: volcano.sh/vgpu-number
  resourceMemoryName: volcano.sh/vgpu-memory
  resourceMemoryPercentageName: volcano.sh/vgpu-memory-percentage
  resourceCoreName: volcano.sh/vgpu-cores
  overwriteEnv: false
  defaultMemory: 0
  defaultCores: 0
  defaultGPUNum: 1
  deviceSplitCount: 10
  deviceMemoryScaling: 1
  deviceCoreScaling: 1
  gpuMemoryFactor: 1
  knownMigGeometries:
  - models: [ "A30" ]
    allowedGeometries:
      - group: group1
        geometries:
        - name: 1g.6gb
          memory: 6144
          count: 4
      - group: group2
        geometries:
        - name: 2g.12gb
          memory: 12288
          count: 2
      - group: group3
        geometries:
        - name: 4g.24gb
          memory: 24576
          count: 1
  - models: [ "A100-SXM4-40GB", "A100-40GB-PCIe", "A100-PCIE-40GB" ]
    allowedGeometries:
      - group: "group1"
        geometries:
        - name: 1g.5gb
          memory: 5120
          count: 7
      - group: "group2"
        geometries:
        - name: 2g.10gb
          memory: 10240
          count: 3
        - name: 1g.5gb
          memory: 5120
          count: 1
      - group: "group3"
        geometries:
        - name: 3g.20gb
          memory: 20480
          count: 2
      - group: "group4"
        geometries:
        - name: 7g.40gb
          memory: 40960
          count: 1
  - models: [ "A100-SXM4-80GB", "A100-80GB-PCIe", "A100-PCIE-80GB" ]
    allowedGeometries:
      - group: "group1"
        geometries:
        - name: 1g.10gb
          memory: 9728
          count: 7
      - group: "group2"
        geometries:
        - name: 2g.20gb
          memory: 19968
          count: 3
        - name: 1g.10gb
          memory: 9728
          count: 1
      - group: "group3"
        geometries:
        - name: 3g.40gb
          memory: 40192
          count: 2
      - group: "group4"
        geometries:
        - name: 7g.80gb
          memory: 80896
          count: 1
`

// UpsertNodeConfigJSON merges nodeName's vGPU config into volcano-vgpu-node-config's config.json
// without clobbering other nodes' entries or pre-existing filterdevices on nodeName.
func UpsertNodeConfigJSON(existingJSON string, nodeName string, cfg api.VGPUConfig) (string, error) {
	var file VolcanoNodeConfigFile
	if strings.TrimSpace(existingJSON) != "" {
		if err := json.Unmarshal([]byte(existingJSON), &file); err != nil {
			return "", fmt.Errorf("parse existing volcano node config: %w", err)
		}
	}

	entry := VolcanoNodeConfigEntry{
		Name:                nodeName,
		OperatingMode:       cfg.OperatingMode,
		DeviceMemoryScaling: cfg.DeviceMemoryScaling,
		DeviceCoreScaling:   cfg.DeviceCoreScaling,
		DeviceSplitCount:    cfg.DeviceSplitCount,
		MIGStrategy:         cfg.MIGStrategy,
		FilterDevices: VolcanoFilterDevices{
			UUID:  []string{},
			Index: []int{},
		},
	}

	replaced := false
	for i := range file.NodeConfig {
		if file.NodeConfig[i].Name == nodeName {
			// Preserve any admin-configured filterdevices on this node.
			if len(file.NodeConfig[i].FilterDevices.UUID) > 0 {
				entry.FilterDevices.UUID = append([]string(nil), file.NodeConfig[i].FilterDevices.UUID...)
			}
			if len(file.NodeConfig[i].FilterDevices.Index) > 0 {
				entry.FilterDevices.Index = append([]int(nil), file.NodeConfig[i].FilterDevices.Index...)
			}
			file.NodeConfig[i] = entry
			replaced = true
			break
		}
	}
	if !replaced {
		file.NodeConfig = append(file.NodeConfig, entry)
	}

	raw, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		return "", fmt.Errorf("marshal volcano node config: %w", err)
	}
	return string(raw), nil
}

// BuildVolcanoDeviceConfigMap constructs the volcano-vgpu-device-config ConfigMap.
func BuildVolcanoDeviceConfigMap(namespace string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      VolcanoDeviceConfigMapName,
			Namespace: namespace,
			Labels: map[string]string{
				"app.kubernetes.io/component": "volcano-vgpu-device-plugin",
			},
		},
		Data: map[string]string{
			"device-config.yaml": defaultVolcanoDeviceConfigYAML,
		},
	}
}

// BuildVolcanoNodeConfigMap constructs or updates volcano-vgpu-node-config for nodeName.
func BuildVolcanoNodeConfigMap(namespace string, existing *corev1.ConfigMap, nodeName string, cfg api.VGPUConfig) (*corev1.ConfigMap, error) {
	var currentJSON string
	if existing != nil && existing.Data != nil {
		currentJSON = existing.Data["config.json"]
	}
	mergedJSON, err := UpsertNodeConfigJSON(currentJSON, nodeName, cfg)
	if err != nil {
		return nil, err
	}

	if existing != nil {
		out := existing.DeepCopy()
		if out.Data == nil {
			out.Data = map[string]string{}
		}
		out.Data["config.json"] = mergedJSON
		return out, nil
	}

	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      VolcanoNodeConfigMapName,
			Namespace: namespace,
			Labels: map[string]string{
				"app.kubernetes.io/component": "volcano-vgpu-node-plugin",
			},
		},
		Data: map[string]string{
			"config.json": mergedJSON,
		},
	}, nil
}

// BuildVolcanoServiceAccount constructs the ServiceAccount for volcano-device-plugin.
func BuildVolcanoServiceAccount(namespace string) *corev1.ServiceAccount {
	return &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      VolcanoServiceAccountName,
			Namespace: namespace,
		},
	}
}

// BuildVolcanoClusterRole constructs the ClusterRole required by volcano-device-plugin.
func BuildVolcanoClusterRole() *rbacv1.ClusterRole {
	return &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{
			Name: VolcanoClusterRoleName,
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
				Verbs:     []string{"get", "list", "update", "patch", "watch"},
			},
			{
				APIGroups: []string{""},
				Resources: []string{"configmaps"},
				Verbs:     []string{"get", "list", "watch", "create", "update"},
			},
		},
	}
}

// BuildVolcanoClusterRoleBinding constructs the ClusterRoleBinding for volcano-device-plugin.
func BuildVolcanoClusterRoleBinding(namespace string) *rbacv1.ClusterRoleBinding {
	return &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name: VolcanoClusterRoleBindingName,
		},
		Subjects: []rbacv1.Subject{
			{
				Kind:      "ServiceAccount",
				Name:      VolcanoServiceAccountName,
				Namespace: namespace,
			},
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     VolcanoClusterRoleName,
		},
	}
}

// EnsureVolcanoSchedulingGuard ensures a pre-existing volcano-device-plugin DaemonSet
// can schedule onto vgpu nodes without evicting pre-existing unlabeled vGPU nodes.
// If the DaemonSet already restricts by NodeGPUModeLabel, it ensures "vgpu" is allowed;
// otherwise it attaches a nodeAffinity excluding passthrough and switching modes.
func EnsureVolcanoSchedulingGuard(ds *appsv1.DaemonSet) bool {
	if ds == nil {
		return false
	}
	spec := &ds.Spec.Template.Spec
	if spec.NodeSelector != nil {
		if val, ok := spec.NodeSelector[api.NodeGPUModeLabel]; ok {
			if val != string(api.GPUModeVGPU) {
				spec.NodeSelector[api.NodeGPUModeLabel] = string(api.GPUModeVGPU)
				return true
			}
			return false
		}
	}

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
		Values:   append([]string(nil), excludedVolcanoModes...),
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
				merged := mergeUniqueSorted(expr.Values, excludedVolcanoModes)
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

func newPrivilegedSecurityContext() *corev1.SecurityContext {
	privileged := true
	allowPrivilegeEscalation := true
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: &allowPrivilegeEscalation,
		Privileged:               &privileged,
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
			Add:  []corev1.Capability{"SYS_ADMIN"},
		},
	}
}

// BuildVolcanoDaemonSet constructs the volcano-device-plugin DaemonSet scoped to vGPU nodes.
func BuildVolcanoDaemonSet(namespace, image string, runtimeClassName ...string) *appsv1.DaemonSet {
	if strings.TrimSpace(image) == "" {
		image = DefaultVolcanoImage
	}

	var rcName *string
	if len(runtimeClassName) > 0 && strings.TrimSpace(runtimeClassName[0]) != "" {
		v := strings.TrimSpace(runtimeClassName[0])
		rcName = &v
	}

	hostPathDir := corev1.HostPathDirectory
	hostPathDirOrCreate := corev1.HostPathDirectoryOrCreate
	maxUnavailable := intstr.FromInt32(1)
	configHash := DeviceConfigHash(BuildVolcanoDeviceConfigMap(namespace))

	return &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      VolcanoDaemonSetName,
			Namespace: namespace,
		},
		Spec: appsv1.DaemonSetSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					VolcanoPodLabelKey: VolcanoPodLabelValue,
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
					Annotations: map[string]string{
						AnnotationDeviceConfigHash: configHash,
					},
					Labels: map[string]string{
						VolcanoPodLabelKey: VolcanoPodLabelValue,
					},
				},
				Spec: corev1.PodSpec{
					NodeSelector: map[string]string{
						api.NodeGPUModeLabel: string(api.GPUModeVGPU),
					},
					RuntimeClassName:   rcName,
					PriorityClassName:  "system-node-critical",
					ServiceAccountName: VolcanoServiceAccountName,
					Tolerations: []corev1.Toleration{
						{Key: "CriticalAddonsOnly", Operator: corev1.TolerationOpExists},
						{Key: "volcano.sh/gpu-memory", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
						{Key: "nvidia.com/gpu", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
					},
					Containers: []corev1.Container{
						{
							Name:  "volcano-device-plugin",
							Image: image,
							Lifecycle: &corev1.Lifecycle{
								PostStart: &corev1.LifecycleHandler{
									Exec: &corev1.ExecAction{
										Command: []string{"/bin/sh", "-c", AtomicLibInstallCommand},
									},
								},
							},
							Env: []corev1.EnvVar{
								{Name: "KLOG_LEVEL", Value: "2"},
								{Name: "DEVICE_CONFIG_NAMESPACE", Value: namespace},
								{
									Name: "NODE_NAME",
									ValueFrom: &corev1.EnvVarSource{
										FieldRef: &corev1.ObjectFieldSelector{FieldPath: "spec.nodeName"},
									},
								},
								{Name: "HOOK_PATH", Value: "/usr/local/vgpu"},
								{Name: "NVIDIA_VISIBLE_DEVICES", Value: "all"},
								{Name: "NVIDIA_MIG_MONITOR_DEVICES", Value: "all"},
								{Name: "NVIDIA_DRIVER_CAPABILITIES", Value: "utility"},
							},
							SecurityContext: newPrivilegedSecurityContext(),
							VolumeMounts: []corev1.VolumeMount{
								{Name: "deviceconfig", MountPath: "/config"},
								{Name: "device-plugin", MountPath: "/var/lib/kubelet/device-plugins"},
								{Name: "lib", MountPath: "/usr/local/vgpu"},
								{Name: "hosttmp", MountPath: "/tmp"},
							},
						},
						{
							Name:    "monitor",
							Image:   image,
							Command: []string{"/bin/bash", "-c", "volcano-vgpu-monitor"},
							Env: []corev1.EnvVar{
								{Name: "KLOG_LEVEL", Value: "2"},
								{Name: "NVIDIA_VISIBLE_DEVICES", Value: "all"},
								{Name: "NVIDIA_MIG_MONITOR_DEVICES", Value: "all"},
								{Name: "HOOK_PATH", Value: "/usr/local/vgpu"},
								{
									Name: "NODE_NAME",
									ValueFrom: &corev1.EnvVarSource{
										FieldRef: &corev1.ObjectFieldSelector{FieldPath: "spec.nodeName"},
									},
								},
							},
							SecurityContext: newPrivilegedSecurityContext(),
							VolumeMounts: []corev1.VolumeMount{
								{Name: "dockers", MountPath: "/run/docker"},
								{Name: "containerds", MountPath: "/run/containerd"},
								{Name: "sysinfo", MountPath: "/sysinfo"},
								{Name: "hostvar", MountPath: "/hostvar"},
								{Name: "hosttmp", MountPath: "/tmp"},
								{Name: "lib", MountPath: "/usr/local/vgpu"},
							},
						},
					},
					Volumes: []corev1.Volume{
						{
							Name: "deviceconfig",
							VolumeSource: corev1.VolumeSource{
								ConfigMap: &corev1.ConfigMapVolumeSource{
									LocalObjectReference: corev1.LocalObjectReference{Name: VolcanoNodeConfigMapName},
								},
							},
						},
						{
							Name: "device-plugin",
							VolumeSource: corev1.VolumeSource{
								HostPath: &corev1.HostPathVolumeSource{Path: "/var/lib/kubelet/device-plugins", Type: &hostPathDir},
							},
						},
						{
							Name: "lib",
							VolumeSource: corev1.VolumeSource{
								HostPath: &corev1.HostPathVolumeSource{Path: "/usr/local/vgpu", Type: &hostPathDirOrCreate},
							},
						},
						{
							Name: "hosttmp",
							VolumeSource: corev1.VolumeSource{
								HostPath: &corev1.HostPathVolumeSource{Path: "/tmp", Type: &hostPathDirOrCreate},
							},
						},
						{
							Name: "dockers",
							VolumeSource: corev1.VolumeSource{
								HostPath: &corev1.HostPathVolumeSource{Path: "/run/docker", Type: &hostPathDirOrCreate},
							},
						},
						{
							Name: "containerds",
							VolumeSource: corev1.VolumeSource{
								HostPath: &corev1.HostPathVolumeSource{Path: "/run/containerd", Type: &hostPathDirOrCreate},
							},
						},
						{
							Name: "sysinfo",
							VolumeSource: corev1.VolumeSource{
								HostPath: &corev1.HostPathVolumeSource{Path: "/sys", Type: &hostPathDir},
							},
						},
						{
							Name: "hostvar",
							VolumeSource: corev1.VolumeSource{
								HostPath: &corev1.HostPathVolumeSource{Path: "/var", Type: &hostPathDir},
							},
						},
					},
				},
			},
		},
	}
}

// DeviceConfigHash computes a short deterministic SHA-256 digest of device-config.yaml.
func DeviceConfigHash(cm *corev1.ConfigMap) string {
	var raw string
	if cm != nil && cm.Data != nil {
		raw = cm.Data["device-config.yaml"]
	}
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:8])
}

// SyncVolcanoDeviceConfigMap updates existing's device-config.yaml if it differs from desired.
func SyncVolcanoDeviceConfigMap(existing, desired *corev1.ConfigMap) bool {
	if existing == nil || desired == nil {
		return false
	}
	if existing.Data != nil && existing.Data["device-config.yaml"] == desired.Data["device-config.yaml"] {
		return false
	}
	if existing.Data == nil {
		existing.Data = map[string]string{}
	}
	existing.Data["device-config.yaml"] = desired.Data["device-config.yaml"]
	return true
}

// SyncVolcanoClusterRole updates existing's rules if they differ from desired.
func SyncVolcanoClusterRole(existing, desired *rbacv1.ClusterRole) bool {
	if existing == nil || desired == nil {
		return false
	}
	if reflect.DeepEqual(existing.Rules, desired.Rules) {
		return false
	}
	existing.Rules = append([]rbacv1.PolicyRule(nil), desired.Rules...)
	return true
}

// SyncVolcanoDaemonSet reconciles managed upgrade fields on an existing volcano-device-plugin
// DaemonSet (container images, atomic libvgpu postStart hook, DEVICE_CONFIG_NAMESPACE env,
// device-config hash annotation, and UpdateStrategy) while preserving existing NodeSelector,
// Affinity, and RuntimeClassName so running workloads and existing vGPU nodes are never disrupted.
func SyncVolcanoDaemonSet(
	existing *appsv1.DaemonSet,
	namespace string,
	image string,
	configHash string,
	strategy api.PluginUpgradeStrategy,
	maxUnavailable int32,
) bool {
	if existing == nil {
		return false
	}
	if strings.TrimSpace(image) == "" {
		image = DefaultVolcanoImage
	}
	if maxUnavailable <= 0 {
		maxUnavailable = 1
	}

	changed := false

	// 1. Sync UpdateStrategy.
	if strategy == api.PluginUpgradeStrategyOnDeleteIdle {
		if existing.Spec.UpdateStrategy.Type != appsv1.OnDeleteDaemonSetStrategyType ||
			existing.Spec.UpdateStrategy.RollingUpdate != nil {
			existing.Spec.UpdateStrategy = appsv1.DaemonSetUpdateStrategy{
				Type: appsv1.OnDeleteDaemonSetStrategyType,
			}
			changed = true
		}
	} else {
		wantMax := intstr.FromInt32(maxUnavailable)
		if existing.Spec.UpdateStrategy.Type != appsv1.RollingUpdateDaemonSetStrategyType ||
			existing.Spec.UpdateStrategy.RollingUpdate == nil ||
			existing.Spec.UpdateStrategy.RollingUpdate.MaxUnavailable == nil ||
			*existing.Spec.UpdateStrategy.RollingUpdate.MaxUnavailable != wantMax {
			existing.Spec.UpdateStrategy = appsv1.DaemonSetUpdateStrategy{
				Type: appsv1.RollingUpdateDaemonSetStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDaemonSet{
					MaxUnavailable: &wantMax,
				},
			}
			changed = true
		}
	}

	// 2. Sync device-config hash annotation when supplied.
	if configHash != "" {
		if existing.Spec.Template.Annotations == nil {
			existing.Spec.Template.Annotations = map[string]string{}
		}
		if existing.Spec.Template.Annotations[AnnotationDeviceConfigHash] != configHash {
			existing.Spec.Template.Annotations[AnnotationDeviceConfigHash] = configHash
			changed = true
		}
	}

	// 3. Sync container images, atomic postStart hook, and DEVICE_CONFIG_NAMESPACE env var.
	wantPostCmd := []string{"/bin/sh", "-c", AtomicLibInstallCommand}
	for i := range existing.Spec.Template.Spec.Containers {
		ctr := &existing.Spec.Template.Spec.Containers[i]
		if ctr.Name != "volcano-device-plugin" && ctr.Name != "monitor" {
			continue
		}
		if ctr.Image != image {
			ctr.Image = image
			changed = true
		}
		if ctr.Name == "volcano-device-plugin" {
			if ctr.Lifecycle == nil ||
				ctr.Lifecycle.PostStart == nil ||
				ctr.Lifecycle.PostStart.Exec == nil ||
				!reflect.DeepEqual(ctr.Lifecycle.PostStart.Exec.Command, wantPostCmd) {
				if ctr.Lifecycle == nil {
					ctr.Lifecycle = &corev1.Lifecycle{}
				}
				ctr.Lifecycle.PostStart = &corev1.LifecycleHandler{
					Exec: &corev1.ExecAction{Command: wantPostCmd},
				}
				changed = true
			}
			if namespace != "" {
				foundNS := false
				for j := range ctr.Env {
					if ctr.Env[j].Name == "DEVICE_CONFIG_NAMESPACE" {
						foundNS = true
						if ctr.Env[j].Value != namespace {
							ctr.Env[j].Value = namespace
							changed = true
						}
					}
				}
				if !foundNS {
					ctr.Env = append(ctr.Env, corev1.EnvVar{
						Name:  "DEVICE_CONFIG_NAMESPACE",
						Value: namespace,
					})
					changed = true
				}
			}
		}
	}

	return changed
}
