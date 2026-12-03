package api

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	// NodeArchLabel records the normalized CPU architecture (x86, arm, c86) reported by maas-agent.
	NodeArchLabel = "maas.sangfor.com/arch"
	// NodeProfileLabelPrefix prefixes per-profile boolean labels (maas.sangfor.com/profile-<name>=true)
	// so heterogeneous nodes with multiple accelerator types can safely match multiple profiles.
	NodeProfileLabelPrefix = "maas.sangfor.com/profile-"
	// NodeAcceleratorLabel records the primary detected accelerator vendor (or comma-joined vendors? No: single vendor or "multi" for valid K8s label values).
	NodeAcceleratorLabel = "maas.sangfor.com/accelerator"
)

// CPUArch represents the normalized CPU architecture classification used for device stack selection.
type CPUArch string

const (
	CPUArchX86 CPUArch = "x86"
	CPUArchARM CPUArch = "arm"
	CPUArchC86 CPUArch = "c86"
)

// IsValid reports whether a is a supported normalized CPUArch.
func (a CPUArch) IsValid() bool {
	switch a {
	case CPUArchX86, CPUArchARM, CPUArchC86:
		return true
	default:
		return false
	}
}

// AcceleratorVendor identifies a supported GPU/NPU/DCU/XPU vendor.
type AcceleratorVendor string

const (
	VendorNVIDIA    AcceleratorVendor = "nvidia"
	VendorAscend    AcceleratorVendor = "ascend"
	VendorHygon     AcceleratorVendor = "hygon"
	VendorKunlunxin AcceleratorVendor = "kunlunxin"
	VendorIluvatar  AcceleratorVendor = "iluvatar"
	VendorMetaX     AcceleratorVendor = "metax"
)

// IsValid reports whether v is a recognized accelerator vendor identifier.
func (v AcceleratorVendor) IsValid() bool {
	switch v {
	case VendorNVIDIA,
		VendorAscend,
		VendorHygon,
		VendorKunlunxin,
		VendorIluvatar,
		VendorMetaX:
		return true
	default:
		return false
	}
}

// AcceleratorDevice describes a detected accelerator card (or group of identical cards) on a node.
type AcceleratorDevice struct {
	Vendor        AcceleratorVendor `json:"vendor"`
	PCIVendorID   string            `json:"pciVendorId,omitempty"`
	PCIDeviceID   string            `json:"pciDeviceId,omitempty"`
	PCIClass      string            `json:"pciClass,omitempty"`
	PCIAddress    string            `json:"pciAddress,omitempty"`
	Model         string            `json:"model,omitempty"`
	Count         int               `json:"count"`
	DriverVersion string            `json:"driverVersion,omitempty"`
	DeviceNodes   []string          `json:"deviceNodes,omitempty"`
}

// NodeHardwareReport is the payload collected on each compute node by maas-agent and reported to maas-manager.
type NodeHardwareReport struct {
	ClusterID     string              `json:"clusterId,omitempty"`
	NodeName      string              `json:"nodeName"`
	NodeUID       string              `json:"nodeUid,omitempty"`
	ReportSeq     uint64              `json:"reportSeq,omitempty"`
	Arch          CPUArch             `json:"arch"`
	RawArch       string              `json:"rawArch,omitempty"`
	CPUVendor     string              `json:"cpuVendor,omitempty"`
	CPUModel      string              `json:"cpuModel,omitempty"`
	OSPrettyName  string              `json:"osPrettyName,omitempty"`
	KernelVersion string              `json:"kernelVersion,omitempty"`
	Devices       []AcceleratorDevice `json:"devices,omitempty"`
	ReportedAt    time.Time           `json:"reportedAt"`
}

// Validate checks that the hardware report has valid K8s node identity, architecture, and device entries.
func (r NodeHardwareReport) Validate() error {
	name := strings.TrimSpace(r.NodeName)
	if name == "" {
		return errors.New("nodeName is required")
	}
	if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
		return fmt.Errorf("invalid nodeName %q: %s", name, strings.Join(errs, "; "))
	}
	if !r.Arch.IsValid() {
		return fmt.Errorf("invalid arch %q: must be x86, arm, or c86", r.Arch)
	}
	for i, d := range r.Devices {
		vendor := strings.TrimSpace(string(d.Vendor))
		if vendor == "" {
			return fmt.Errorf("devices[%d].vendor is required", i)
		}
		if errs := validation.IsValidLabelValue(vendor); len(errs) > 0 {
			return fmt.Errorf("devices[%d].vendor %q is not a valid label value: %s", i, vendor, strings.Join(errs, "; "))
		}
		if d.Count < 0 {
			return fmt.Errorf("devices[%d].count must be non-negative", i)
		}
	}
	return nil
}

// Vendors returns a sorted, deduplicated list of accelerator vendors present with Count > 0.
func (r NodeHardwareReport) Vendors() []AcceleratorVendor {
	seen := make(map[AcceleratorVendor]struct{}, len(r.Devices))
	for _, d := range r.Devices {
		if d.Count <= 0 || strings.TrimSpace(string(d.Vendor)) == "" {
			continue
		}
		seen[d.Vendor] = struct{}{}
	}
	out := make([]AcceleratorVendor, 0, len(seen))
	for v := range seen {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// ProfileKeys returns the canonical sorted "<arch>-<vendor>" keys derived from this report.
func (r NodeHardwareReport) ProfileKeys() []string {
	vendors := r.Vendors()
	keys := make([]string, 0, len(vendors))
	for _, v := range vendors {
		keys = append(keys, fmt.Sprintf("%s-%s", r.Arch, v))
	}
	return keys
}

// ProfileLabelKey returns the Kubernetes node label key for a device stack profile.
func ProfileLabelKey(profileName string) string {
	return NodeProfileLabelPrefix + profileName
}
