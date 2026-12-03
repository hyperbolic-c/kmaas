package devicestack

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/yaml"
)

const (
	DefaultConfigMapName      = "maas-device-stack-config"
	DefaultConfigMapNamespace = "maas-system"
	ConfigDataKey             = "profiles.yaml"

	TemplateNvidiaPassthrough = "nvidia-passthrough"

	AnnotationComponentConfigHash = "maas.sangfor.com/device-stack-config-hash"
	LabelDeviceStackProfile       = "maas.sangfor.com/device-stack-profile"
	LabelDeviceStackComponent     = "maas.sangfor.com/device-stack-component"

	// maxProfileNameLen leaves room for the "profile-" prefix inside the 63-char K8s label name limit.
	maxProfileNameLen = 63 - len("profile-")
)

// DeviceStackConfig defines the declarative hardware-profile-to-component mapping stored in ConfigMap.
type DeviceStackConfig struct {
	Version  string              `json:"version"`
	Profiles []DeviceProfileSpec `json:"profiles"`
}

// DeviceProfileSpec associates a hardware match rule with the components to install.
type DeviceProfileSpec struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Match       ProfileMatch    `json:"match"`
	Components  []ComponentSpec `json:"components"`
}

// ProfileMatch specifies which node architecture and accelerator vendor activate a profile.
type ProfileMatch struct {
	Arch   api.CPUArch           `json:"arch"`
	Vendor api.AcceleratorVendor `json:"vendor"`
}

// ComponentSpec defines a Kubernetes workload component belonging to a device stack profile.
type ComponentSpec struct {
	Name                         string            `json:"name"`
	Kind                         string            `json:"kind,omitempty"`
	Namespace                    string            `json:"namespace,omitempty"`
	ResourceName                 string            `json:"resourceName,omitempty"`
	ServiceAccountName           string            `json:"serviceAccountName,omitempty"`
	AutomountServiceAccountToken bool              `json:"automountServiceAccountToken,omitempty"`
	NeedsKubeRBAC                bool              `json:"needsKubeRbac,omitempty"`
	ExpectedNodeResource         string            `json:"expectedNodeResource,omitempty"`
	Template                     string            `json:"template,omitempty"`
	Image                        string            `json:"image"`
	Command                      []string          `json:"command,omitempty"`
	Args                         []string          `json:"args,omitempty"`
	Env                          map[string]string `json:"env,omitempty"`
	HostPaths                    []HostPathMount   `json:"hostPaths,omitempty"`
	Privileged                   bool              `json:"privileged,omitempty"`
	RuntimeClassName             string            `json:"runtimeClassName,omitempty"`
	PriorityClassName            string            `json:"priorityClassName,omitempty"`
	PodLabels                    map[string]string `json:"podLabels,omitempty"`
	Tolerations                  []TolerationSpec  `json:"tolerations,omitempty"`
	Enabled                      *bool             `json:"enabled,omitempty"`
}

// HostPathMount describes a hostPath volume + container volumeMount for a device plugin component.
type HostPathMount struct {
	Name      string `json:"name"`
	HostPath  string `json:"hostPath"`
	MountPath string `json:"mountPath"`
	ReadOnly  bool   `json:"readOnly,omitempty"`
	Type      string `json:"type,omitempty"`
}

// TolerationSpec describes a Kubernetes Pod toleration in declarative config form.
type TolerationSpec struct {
	Key      string `json:"key,omitempty"`
	Operator string `json:"operator,omitempty"`
	Value    string `json:"value,omitempty"`
	Effect   string `json:"effect,omitempty"`
}

// IsEnabled reports whether the component is enabled (defaults to true).
func (c ComponentSpec) IsEnabled() bool {
	if c.Enabled == nil {
		return true
	}
	return *c.Enabled
}

// EffectiveKind returns the normalized Kubernetes workload kind (defaults to DaemonSet).
func (c ComponentSpec) EffectiveKind() string {
	if strings.TrimSpace(c.Kind) == "" {
		return "DaemonSet"
	}
	return strings.TrimSpace(c.Kind)
}

// EffectiveNamespace returns the target namespace for the component.
func (c ComponentSpec) EffectiveNamespace(fallback string) string {
	if ns := strings.TrimSpace(c.Namespace); ns != "" {
		return ns
	}
	if strings.TrimSpace(fallback) != "" {
		return fallback
	}
	return manifests.DefaultPluginNamespace
}

// EffectiveResourceName returns the Kubernetes DaemonSet name for this component.
func (c ComponentSpec) EffectiveResourceName() string {
	if n := strings.TrimSpace(c.ResourceName); n != "" {
		return n
	}
	if c.Template == TemplateNvidiaPassthrough {
		return manifests.PassthroughDaemonSetName
	}
	return strings.TrimSpace(c.Name)
}

// EffectiveServiceAccountName returns the ServiceAccount name used by this component.
func (c ComponentSpec) EffectiveServiceAccountName() string {
	if sa := strings.TrimSpace(c.ServiceAccountName); sa != "" {
		return sa
	}
	if c.Template == TemplateNvidiaPassthrough {
		return manifests.PassthroughServiceAccountName
	}
	return c.EffectiveResourceName()
}

// StablePodSelector returns the immutable label selector used by the component DaemonSet.
func (c ComponentSpec) StablePodSelector() map[string]string {
	if c.Template == TemplateNvidiaPassthrough {
		return map[string]string{
			manifests.PassthroughPodLabelKey: manifests.PassthroughPodLabelValue,
		}
	}
	return map[string]string{
		"app.kubernetes.io/name": c.EffectiveResourceName(),
	}
}

// Validate checks that the DeviceStackConfig is well-formed, globally collision-free,
// respects reserved workload names, and stays within allowedPluginNamespace (when non-empty).
func (cfg DeviceStackConfig) Validate(allowedPluginNamespace ...string) error {
	if len(cfg.Profiles) == 0 {
		return errors.New("profiles must not be empty")
	}
	restrictNS := ""
	if len(allowedPluginNamespace) > 0 {
		restrictNS = strings.TrimSpace(allowedPluginNamespace[0])
	}

	seenProfiles := make(map[string]struct{}, len(cfg.Profiles))
	seenResources := make(map[string]string) // "ns/resourceName" -> profileName

	for i, p := range cfg.Profiles {
		name := strings.TrimSpace(p.Name)
		if name == "" {
			return fmt.Errorf("profiles[%d].name is required", i)
		}
		if len(name) > maxProfileNameLen {
			return fmt.Errorf("profile name %q exceeds maximum length %d", name, maxProfileNameLen)
		}
		if errs := validation.IsValidLabelValue(name); len(errs) > 0 {
			return fmt.Errorf("profile name %q is not a valid label segment: %s", name, strings.Join(errs, "; "))
		}
		if _, dup := seenProfiles[name]; dup {
			return fmt.Errorf("duplicate profile name %q", name)
		}
		seenProfiles[name] = struct{}{}

		if !p.Match.Arch.IsValid() {
			return fmt.Errorf("profile %q has invalid match.arch %q", name, p.Match.Arch)
		}
		vendor := strings.TrimSpace(string(p.Match.Vendor))
		if vendor == "" {
			return fmt.Errorf("profile %q has empty match.vendor", name)
		}
		if errs := validation.IsValidLabelValue(vendor); len(errs) > 0 {
			return fmt.Errorf("profile %q has invalid match.vendor %q: %s", name, vendor, strings.Join(errs, "; "))
		}
		if len(p.Components) == 0 {
			return fmt.Errorf("profile %q must define at least one component", name)
		}

		seenComp := make(map[string]struct{}, len(p.Components))
		for j, c := range p.Components {
			cname := strings.TrimSpace(c.Name)
			if cname == "" {
				return fmt.Errorf("profile %q components[%d].name is required", name, j)
			}
			if _, dup := seenComp[cname]; dup {
				return fmt.Errorf("profile %q has duplicate component %q", name, cname)
			}
			seenComp[cname] = struct{}{}

			if c.EffectiveKind() != "DaemonSet" {
				return fmt.Errorf("profile %q component %q has unsupported kind %q (supported: DaemonSet)", name, cname, c.EffectiveKind())
			}
			resName := c.EffectiveResourceName()
			if errs := validation.IsDNS1123Subdomain(resName); len(errs) > 0 {
				return fmt.Errorf("profile %q component %q has invalid resourceName %q: %s", name, cname, resName, strings.Join(errs, "; "))
			}

			// Reserve volcano-device-plugin (owned by reconciler/upgrader) and canonical NVIDIA DS name (H9).
			if resName == manifests.VolcanoDaemonSetName {
				return fmt.Errorf("profile %q component %q cannot use reserved resourceName %q", name, cname, manifests.VolcanoDaemonSetName)
			}
			if resName == manifests.PassthroughDaemonSetName && c.Template != TemplateNvidiaPassthrough {
				return fmt.Errorf("profile %q component %q cannot use reserved resourceName %q without template %q",
					name, cname, manifests.PassthroughDaemonSetName, TemplateNvidiaPassthrough)
			}

			effNS := c.EffectiveNamespace(restrictNS)
			if restrictNS != "" && effNS != restrictNS {
				return fmt.Errorf("profile %q component %q namespace %q is outside allowed plugin namespace %q",
					name, cname, effNS, restrictNS)
			}

			resKey := effNS + "/" + resName
			if ownerProfile, exists := seenResources[resKey]; exists {
				return fmt.Errorf("duplicate managed resource %q claimed by profiles %q and %q", resKey, ownerProfile, name)
			}
			seenResources[resKey] = name

			if strings.TrimSpace(c.Image) == "" && c.Template != TemplateNvidiaPassthrough {
				return fmt.Errorf("profile %q component %q image is required", name, cname)
			}

			for _, hp := range c.HostPaths {
				if strings.TrimSpace(hp.Name) == "" {
					return fmt.Errorf("profile %q component %q has hostPath with empty name", name, cname)
				}
				if !strings.HasPrefix(hp.HostPath, "/") || !strings.HasPrefix(hp.MountPath, "/") {
					return fmt.Errorf("profile %q component %q hostPath %q must use absolute paths", name, cname, hp.Name)
				}
			}

			for k, v := range c.PodLabels {
				if errs := validation.IsQualifiedName(k); len(errs) > 0 {
					return fmt.Errorf("profile %q component %q invalid podLabel key %q: %s", name, cname, k, strings.Join(errs, "; "))
				}
				if errs := validation.IsValidLabelValue(v); len(errs) > 0 {
					return fmt.Errorf("profile %q component %q invalid podLabel value %q: %s", name, cname, v, strings.Join(errs, "; "))
				}
			}
		}
	}
	return nil
}

// MatchProfiles returns all configured profiles matching the reported node hardware, sorted by profile name.
func (cfg DeviceStackConfig) MatchProfiles(report api.NodeHardwareReport) []DeviceProfileSpec {
	vendors := report.Vendors()
	if len(vendors) == 0 {
		return nil
	}
	vendorSet := make(map[api.AcceleratorVendor]struct{}, len(vendors))
	for _, v := range vendors {
		vendorSet[v] = struct{}{}
	}
	var matched []DeviceProfileSpec
	for _, p := range cfg.Profiles {
		if p.Match.Arch == report.Arch {
			if _, ok := vendorSet[p.Match.Vendor]; ok {
				matched = append(matched, p)
			}
		}
	}
	sort.Slice(matched, func(i, j int) bool { return matched[i].Name < matched[j].Name })
	return matched
}

// ParseConfigMap extracts and validates DeviceStackConfig along with a deterministic config hash.
func ParseConfigMap(cm *corev1.ConfigMap, allowedPluginNamespace ...string) (DeviceStackConfig, string, error) {
	if cm == nil || cm.Data == nil {
		return DeviceStackConfig{}, "", fmt.Errorf("configmap %s has no data", DefaultConfigMapName)
	}
	raw := cm.Data[ConfigDataKey]
	if strings.TrimSpace(raw) == "" {
		return DeviceStackConfig{}, "", fmt.Errorf("configmap %s is missing key %q", cm.Name, ConfigDataKey)
	}
	var cfg DeviceStackConfig
	if err := yaml.UnmarshalStrict([]byte(raw), &cfg); err != nil {
		return DeviceStackConfig{}, "", fmt.Errorf("parse %s: %w", ConfigDataKey, err)
	}
	if err := cfg.Validate(allowedPluginNamespace...); err != nil {
		return DeviceStackConfig{}, "", fmt.Errorf("validate %s: %w", ConfigDataKey, err)
	}
	sum := sha256.Sum256([]byte(raw))
	return cfg, hex.EncodeToString(sum[:8]), nil
}

// DefaultDeviceStackConfig returns the built-in 7-profile matrix covering x86-nvidia,
// arm-ascend, arm-iluvatar (天数), c86-hygon, c86-kunlunxin, c86-iluvatar (天数), and c86-metax (沐曦).
func DefaultDeviceStackConfig(pluginNamespace, nvidiaImage, nvidiaRuntimeClass string) DeviceStackConfig {
	if strings.TrimSpace(pluginNamespace) == "" {
		pluginNamespace = manifests.DefaultPluginNamespace
	}
	if strings.TrimSpace(nvidiaImage) == "" {
		nvidiaImage = manifests.DefaultPassthroughImage
	}

	kubeletPluginMount := HostPathMount{
		Name:      "device-plugin",
		HostPath:  manifests.KubeletDevicePluginsPath,
		MountPath: manifests.KubeletDevicePluginsPath,
		Type:      string(corev1.HostPathDirectory),
	}

	return DeviceStackConfig{
		Version: "v1",
		Profiles: []DeviceProfileSpec{
			{
				Name:        "x86-nvidia",
				Description: "NVIDIA GPU passthrough stack on x86_64 hosts",
				Match:       ProfileMatch{Arch: api.CPUArchX86, Vendor: api.VendorNVIDIA},
				Components: []ComponentSpec{
					{
						Name:                 "nvidia-device-plugin",
						Kind:                 "DaemonSet",
						Namespace:            pluginNamespace,
						ResourceName:         manifests.PassthroughDaemonSetName,
						Template:             TemplateNvidiaPassthrough,
						Image:                nvidiaImage,
						RuntimeClassName:     nvidiaRuntimeClass,
						ExpectedNodeResource: string(checker.ResourceNvidiaGPU),
					},
				},
			},
			{
				Name:        "arm-ascend",
				Description: "Huawei Ascend NPU device plugin stack on ARM64 hosts",
				Match:       ProfileMatch{Arch: api.CPUArchARM, Vendor: api.VendorAscend},
				Components: []ComponentSpec{
					{
						Name:                         "ascend-device-plugin",
						Kind:                         "DaemonSet",
						Namespace:                    pluginNamespace,
						ResourceName:                 "ascend-device-plugin-daemonset",
						Image:                        "swr.cn-south-1.myhuaweicloud.com/ascendhub/ascend-k8sdeviceplugin:v6.0.0",
						AutomountServiceAccountToken: true,
						NeedsKubeRBAC:                true,
						Privileged:                   true,
						Env: map[string]string{
							"NODE_NAME": "",
						},
						HostPaths: []HostPathMount{
							kubeletPluginMount,
							{Name: "ascend-driver", HostPath: "/usr/local/Ascend/driver", MountPath: "/usr/local/Ascend/driver", ReadOnly: true, Type: string(corev1.HostPathDirectoryOrCreate)},
							{Name: "ascend-log", HostPath: "/var/log/mindx-dl/devicePlugin", MountPath: "/var/log/mindx-dl/devicePlugin", Type: string(corev1.HostPathDirectoryOrCreate)},
						},
						Tolerations: []TolerationSpec{
							{Key: "CriticalAddonsOnly", Operator: string(corev1.TolerationOpExists)},
							{Key: "huawei.com/Ascend910", Operator: string(corev1.TolerationOpExists), Effect: string(corev1.TaintEffectNoSchedule)},
							{Key: "huawei.com/Ascend310P", Operator: string(corev1.TolerationOpExists), Effect: string(corev1.TaintEffectNoSchedule)},
						},
					},
				},
			},
			{
				Name:        "arm-iluvatar",
				Description: "Iluvatar CoreX (天数智芯) GPU device plugin stack on ARM64 hosts",
				Match:       ProfileMatch{Arch: api.CPUArchARM, Vendor: api.VendorIluvatar},
				Components: []ComponentSpec{
					{
						Name:         "iluvatar-device-plugin",
						Kind:         "DaemonSet",
						Namespace:    pluginNamespace,
						ResourceName: "iluvatar-device-plugin-arm",
						Image:        "registry.iluvatar.com/corex/ix-device-plugin:v4.2.0-arm64",
						Privileged:   true,
						HostPaths: []HostPathMount{
							kubeletPluginMount,
							{Name: "host-dev", HostPath: "/dev", MountPath: "/dev", Type: string(corev1.HostPathDirectory)},
						},
						Tolerations: []TolerationSpec{
							{Key: "CriticalAddonsOnly", Operator: string(corev1.TolerationOpExists)},
							{Key: "iluvatar.ai/gpu", Operator: string(corev1.TolerationOpExists), Effect: string(corev1.TaintEffectNoSchedule)},
						},
					},
				},
			},
			{
				Name:        "c86-hygon",
				Description: "Hygon DCU device plugin stack on C86 (Hygon) hosts",
				Match:       ProfileMatch{Arch: api.CPUArchC86, Vendor: api.VendorHygon},
				Components: []ComponentSpec{
					{
						Name:         "hygon-dcu-device-plugin",
						Kind:         "DaemonSet",
						Namespace:    pluginNamespace,
						ResourceName: "hygon-dcu-device-plugin",
						Image:        "registry.hygon.cn/dcu/k8s-dcu-device-plugin:v1.2.0",
						Privileged:   true,
						HostPaths: []HostPathMount{
							kubeletPluginMount,
							{Name: "sys", HostPath: "/sys", MountPath: "/sys", ReadOnly: true, Type: string(corev1.HostPathDirectory)},
							{Name: "dev", HostPath: "/dev", MountPath: "/dev", Type: string(corev1.HostPathDirectory)},
						},
						Tolerations: []TolerationSpec{
							{Key: "CriticalAddonsOnly", Operator: string(corev1.TolerationOpExists)},
							{Key: "hygon.com/dcu", Operator: string(corev1.TolerationOpExists), Effect: string(corev1.TaintEffectNoSchedule)},
						},
					},
				},
			},
			{
				Name:        "c86-kunlunxin",
				Description: "Baidu Kunlunxin XPU device plugin stack on C86 (Hygon) hosts",
				Match:       ProfileMatch{Arch: api.CPUArchC86, Vendor: api.VendorKunlunxin},
				Components: []ComponentSpec{
					{
						Name:         "kunlunxin-device-plugin",
						Kind:         "DaemonSet",
						Namespace:    pluginNamespace,
						ResourceName: "kunlunxin-device-plugin",
						Image:        "registry.baidubce.com/kunlunxin/k8s-device-plugin:v1.4.0",
						Privileged:   true,
						HostPaths: []HostPathMount{
							kubeletPluginMount,
							{Name: "dev", HostPath: "/dev", MountPath: "/dev", Type: string(corev1.HostPathDirectory)},
							{Name: "sys", HostPath: "/sys", MountPath: "/sys", ReadOnly: true, Type: string(corev1.HostPathDirectory)},
						},
						Tolerations: []TolerationSpec{
							{Key: "CriticalAddonsOnly", Operator: string(corev1.TolerationOpExists)},
							{Key: "baidu.com/xpu", Operator: string(corev1.TolerationOpExists), Effect: string(corev1.TaintEffectNoSchedule)},
						},
					},
				},
			},
			{
				Name:        "c86-iluvatar",
				Description: "Iluvatar CoreX (天数智芯) GPU device plugin stack on C86 (Hygon) hosts",
				Match:       ProfileMatch{Arch: api.CPUArchC86, Vendor: api.VendorIluvatar},
				Components: []ComponentSpec{
					{
						Name:         "iluvatar-device-plugin",
						Kind:         "DaemonSet",
						Namespace:    pluginNamespace,
						ResourceName: "iluvatar-device-plugin-c86",
						Image:        "registry.iluvatar.com/corex/ix-device-plugin:v4.2.0-amd64",
						Privileged:   true,
						HostPaths: []HostPathMount{
							kubeletPluginMount,
							{Name: "host-dev", HostPath: "/dev", MountPath: "/dev", Type: string(corev1.HostPathDirectory)},
						},
						Tolerations: []TolerationSpec{
							{Key: "CriticalAddonsOnly", Operator: string(corev1.TolerationOpExists)},
							{Key: "iluvatar.ai/gpu", Operator: string(corev1.TolerationOpExists), Effect: string(corev1.TaintEffectNoSchedule)},
						},
					},
				},
			},
			{
				Name:        "c86-metax",
				Description: "MetaX (沐曦) GPU device plugin stack on C86 (Hygon) hosts",
				Match:       ProfileMatch{Arch: api.CPUArchC86, Vendor: api.VendorMetaX},
				Components: []ComponentSpec{
					{
						Name:         "metax-device-plugin",
						Kind:         "DaemonSet",
						Namespace:    pluginNamespace,
						ResourceName: "metax-device-plugin",
						Image:        "cr.metax-tech.com/public/metax-gpu-device-plugin:v2.1.0",
						Privileged:   true,
						HostPaths: []HostPathMount{
							kubeletPluginMount,
							{Name: "host-dev", HostPath: "/dev", MountPath: "/dev", Type: string(corev1.HostPathDirectory)},
							{Name: "mxdriver", HostPath: "/opt/mxdriver", MountPath: "/opt/mxdriver", ReadOnly: true, Type: string(corev1.HostPathDirectoryOrCreate)},
						},
						Tolerations: []TolerationSpec{
							{Key: "CriticalAddonsOnly", Operator: string(corev1.TolerationOpExists)},
							{Key: "metax-tech.com/gpu", Operator: string(corev1.TolerationOpExists), Effect: string(corev1.TaintEffectNoSchedule)},
						},
					},
				},
			},
		},
	}
}

// BuildDefaultConfigMap constructs the default maas-device-stack-config ConfigMap.
func BuildDefaultConfigMap(namespace, name, pluginNamespace, nvidiaImage, nvidiaRuntimeClass string) (*corev1.ConfigMap, error) {
	if strings.TrimSpace(namespace) == "" {
		namespace = DefaultConfigMapNamespace
	}
	if strings.TrimSpace(name) == "" {
		name = DefaultConfigMapName
	}
	cfg := DefaultDeviceStackConfig(pluginNamespace, nvidiaImage, nvidiaRuntimeClass)
	raw, err := yaml.Marshal(cfg)
	if err != nil {
		return nil, fmt.Errorf("marshal default device stack config: %w", err)
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				manifests.LabelManagedBy:      manifests.ManagedByMaasManager,
				"app.kubernetes.io/component": "device-stack-config",
			},
		},
		Data: map[string]string{
			ConfigDataKey: string(raw),
		},
	}, nil
}
