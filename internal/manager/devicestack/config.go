package devicestack

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"
)

const (
	DefaultConfigMapName      = "maas-device-stack-config"
	DefaultConfigMapNamespace = "maas-system"
	ConfigDataKey             = "profiles.yaml"

	TemplateNvidiaPassthrough = api.TemplateNvidiaPassthrough

	AnnotationComponentConfigHash = "maas.sangfor.com/device-stack-config-hash"
	LabelDeviceStackProfile       = "maas.sangfor.com/device-stack-profile"
	LabelDeviceStackComponent     = "maas.sangfor.com/device-stack-component"
)

// Type aliases preserve internal package compatibility while sharing the canonical
// declarative schema in pkg/api with maas-controller and external host frameworks.
type (
	DeviceStackConfig = api.DeviceStackConfig
	DeviceProfileSpec = api.DeviceProfileSpec
	ProfileMatch      = api.ProfileMatch
	ComponentSpec     = api.ComponentSpec
	HostPathMount     = api.HostPathMount
	TolerationSpec    = api.TolerationSpec
)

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
