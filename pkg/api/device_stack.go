package api

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	DefaultPluginNamespace        = "kube-system"
	PassthroughDaemonSetName      = "nvidia-device-plugin-daemonset"
	PassthroughServiceAccountName = "nvidia-device-plugin"
	PassthroughPodLabelKey        = "name"
	PassthroughPodLabelValue      = "nvidia-device-plugin-ds"
	VolcanoDaemonSetName          = "volcano-device-plugin"

	TemplateNvidiaPassthrough = "nvidia-passthrough"

	// maxProfileNameLen leaves room for the "profile-" prefix inside the 63-char K8s label name limit.
	maxProfileNameLen = 63 - len("profile-")
)

// DeviceStackConfig defines the declarative hardware-profile-to-component mapping
// shared between maas-controller (PG desired state) and maas-manager (K8s reconciliation).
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

// ProfileMatch specifies which node architecture, accelerator vendor, and optional device mode activate a profile.
type ProfileMatch struct {
	Arch         CPUArch           `json:"arch"`
	Vendor       AcceleratorVendor `json:"vendor"`
	// Mode optionally scopes a profile to a specific device mode (e.g., "passthrough", "vgpu", "vnpu").
	// When omitted, defaults to "passthrough".
	Mode GPUMode `json:"mode,omitempty"`
	// ModeLabelKey optionally overrides the node label key inspected for Mode matching
	// (defaults to NodeDeviceModeLabel(Vendor)).
	ModeLabelKey string `json:"modeLabelKey,omitempty"`
}

// EffectiveMode returns the normalized device mode for this profile (defaults to passthrough).
func (m ProfileMatch) EffectiveMode() GPUMode {
	s := strings.TrimSpace(string(m.Mode))
	if s == "" {
		return GPUModePassthrough
	}
	return GPUMode(s)
}

// EffectiveModeLabelKey returns the node label key tracking device mode for this profile's vendor.
func (m ProfileMatch) EffectiveModeLabelKey() string {
	if k := strings.TrimSpace(m.ModeLabelKey); k != "" {
		return k
	}
	return NodeDeviceModeLabel(m.Vendor)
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
	return DefaultPluginNamespace
}

// EffectiveResourceName returns the Kubernetes DaemonSet name for this component.
func (c ComponentSpec) EffectiveResourceName() string {
	if n := strings.TrimSpace(c.ResourceName); n != "" {
		return n
	}
	if c.Template == TemplateNvidiaPassthrough {
		return PassthroughDaemonSetName
	}
	return strings.TrimSpace(c.Name)
}

// EffectiveServiceAccountName returns the ServiceAccount name used by this component.
func (c ComponentSpec) EffectiveServiceAccountName() string {
	if sa := strings.TrimSpace(c.ServiceAccountName); sa != "" {
		return sa
	}
	if c.Template == TemplateNvidiaPassthrough {
		return PassthroughServiceAccountName
	}
	return c.EffectiveResourceName()
}

// StablePodSelector returns the immutable label selector used by the component DaemonSet.
func (c ComponentSpec) StablePodSelector() map[string]string {
	if c.Template == TemplateNvidiaPassthrough {
		return map[string]string{
			PassthroughPodLabelKey: PassthroughPodLabelValue,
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

			if resName == VolcanoDaemonSetName {
				return fmt.Errorf("profile %q component %q cannot use reserved resourceName %q", name, cname, VolcanoDaemonSetName)
			}
			if resName == PassthroughDaemonSetName && c.Template != TemplateNvidiaPassthrough {
				return fmt.Errorf("profile %q component %q cannot use reserved resourceName %q without template %q",
					name, cname, PassthroughDaemonSetName, TemplateNvidiaPassthrough)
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

			if strings.TrimSpace(c.Image) == "" && strings.TrimSpace(c.Template) == "" {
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

// MatchProfiles returns all configured passthrough/default profiles matching the reported node hardware, sorted by profile name.
func (cfg DeviceStackConfig) MatchProfiles(report NodeHardwareReport) []DeviceProfileSpec {
	return cfg.MatchProfilesForNode(report, nil)
}

// MatchProfilesForNode returns all configured profiles matching the reported node hardware AND
// the node's current per-vendor device mode labels. When a node has a mode label set to a virtualized
// mode (e.g., vgpu/vnpu) and an explicit profile exists for that mode, only the virtualized profile
// is matched; if no explicit virtualized profile exists, the passthrough profile is still returned
// so DeviceStack can report a clean Skipped(NodeInVirtualizedMode) status instead of Unsupported.
func (cfg DeviceStackConfig) MatchProfilesForNode(report NodeHardwareReport, nodeLabels map[string]string) []DeviceProfileSpec {
	vendors := report.Vendors()
	if len(vendors) == 0 {
		return nil
	}
	vendorSet := make(map[AcceleratorVendor]struct{}, len(vendors))
	for _, v := range vendors {
		vendorSet[v] = struct{}{}
	}

	// First pass: check whether an explicit profile exists for each (arch, vendor, activeNodeMode).
	hasExplicitForMode := make(map[AcceleratorVendor]bool)
	for _, p := range cfg.Profiles {
		if p.Match.Arch != report.Arch {
			continue
		}
		if _, ok := vendorSet[p.Match.Vendor]; !ok {
			continue
		}
		nodeMode := GPUModePassthrough
		if nodeLabels != nil {
			if raw := strings.TrimSpace(nodeLabels[p.Match.EffectiveModeLabelKey()]); raw != "" {
				nodeMode = GPUMode(raw)
			}
		}
		if nodeMode != GPUModePassthrough && p.Match.EffectiveMode() == nodeMode {
			hasExplicitForMode[p.Match.Vendor] = true
		}
	}

	var matched []DeviceProfileSpec
	for _, p := range cfg.Profiles {
		if p.Match.Arch != report.Arch {
			continue
		}
		if _, ok := vendorSet[p.Match.Vendor]; !ok {
			continue
		}
		nodeMode := GPUModePassthrough
		if nodeLabels != nil {
			if raw := strings.TrimSpace(nodeLabels[p.Match.EffectiveModeLabelKey()]); raw != "" {
				nodeMode = GPUMode(raw)
			}
		}
		profMode := p.Match.EffectiveMode()
		if hasExplicitForMode[p.Match.Vendor] {
			if profMode == nodeMode {
				matched = append(matched, p)
			}
			continue
		}
		// Default fallback: match passthrough profiles (which will cleanly skip during switching/virtualized modes).
		if profMode == GPUModePassthrough {
			matched = append(matched, p)
		}
	}
	sort.Slice(matched, func(i, j int) bool { return matched[i].Name < matched[j].Name })
	return matched
}

// Hash returns a short deterministic SHA-256 digest of the DeviceStackConfig.
func (cfg DeviceStackConfig) Hash() string {
	raw, _ := json.Marshal(cfg)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:8])
}
