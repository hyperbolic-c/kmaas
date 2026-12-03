package api

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func TestNodeHardwareReportValidateAndProfiles(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	rep := NodeHardwareReport{
		ClusterID: "gpu-cluster-1",
		NodeName:  "c86-node-1",
		Arch:      CPUArchC86,
		RawArch:   "amd64",
		CPUVendor: "HygonGenuine",
		Devices: []AcceleratorDevice{
			{Vendor: VendorMetaX, PCIVendorID: "0x9999", Count: 4},
			{Vendor: VendorHygon, PCIVendorID: "0x1d94", Count: 8},
			{Vendor: VendorHygon, PCIVendorID: "0x1d94", Count: 1}, // duplicate vendor deduplicated
			{Vendor: VendorNVIDIA, PCIVendorID: "0x10de", Count: 0},
		},
		ReportedAt: now,
	}
	if err := rep.Validate(); err != nil {
		t.Fatalf("expected valid report, got %v", err)
	}
	wantKeys := []string{"c86-hygon", "c86-metax"}
	if got := rep.ProfileKeys(); !reflect.DeepEqual(got, wantKeys) {
		t.Fatalf("expected profile keys %v, got %v", wantKeys, got)
	}
	if ProfileLabelKey("c86-hygon") != "maas.sangfor.com/profile-c86-hygon" {
		t.Fatalf("unexpected profile label key: %q", ProfileLabelKey("c86-hygon"))
	}

	// JSON round-trip.
	raw, err := json.Marshal(rep)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	var decoded NodeHardwareReport
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if decoded.Arch != CPUArchC86 || len(decoded.Devices) != 4 {
		t.Fatalf("unexpected round-trip report: %+v", decoded)
	}

	// Validation errors (including invalid K8s node names and label values).
	badCases := []NodeHardwareReport{
		{Arch: CPUArchX86},
		{NodeName: "INVALID_NODE_NAME", Arch: CPUArchX86},
		{NodeName: "n1", Arch: CPUArch("mips")},
		{NodeName: "n1", Arch: CPUArchARM, Devices: []AcceleratorDevice{{Count: 1}}},
		{NodeName: "n1", Arch: CPUArchARM, Devices: []AcceleratorDevice{{Vendor: AcceleratorVendor("bad vendor!"), Count: 1}}},
		{NodeName: "n1", Arch: CPUArchARM, Devices: []AcceleratorDevice{{Vendor: VendorAscend, Count: -1}}},
	}
	for i, tc := range badCases {
		if err := tc.Validate(); err == nil {
			t.Fatalf("case %d: expected validation error for %+v", i, tc)
		}
	}

	if !VendorIluvatar.IsValid() || !VendorKunlunxin.IsValid() || !VendorMetaX.IsValid() {
		t.Fatalf("expected domestic vendors valid")
	}
	if AcceleratorVendor("unknown").IsValid() {
		t.Fatalf("expected unknown vendor invalid")
	}
}
