package devicestack

import (
	"reflect"
	"testing"

	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
)

func TestDefaultConfigMapRoundTripAndMatching(t *testing.T) {
	cm, err := BuildDefaultConfigMap("", "", "", "", "nvidia")
	if err != nil {
		t.Fatalf("BuildDefaultConfigMap failed: %v", err)
	}
	if cm.Name != DefaultConfigMapName || cm.Namespace != DefaultConfigMapNamespace {
		t.Fatalf("unexpected CM meta: %s/%s", cm.Namespace, cm.Name)
	}

	cfg, hash, err := ParseConfigMap(cm)
	if err != nil {
		t.Fatalf("ParseConfigMap failed: %v", err)
	}
	if hash == "" || len(cfg.Profiles) != 7 {
		t.Fatalf("expected 7 default profiles and non-empty hash, got len=%d hash=%q", len(cfg.Profiles), hash)
	}

	cases := []struct {
		arch    api.CPUArch
		vendors []api.AcceleratorVendor
		want    []string
	}{
		{api.CPUArchX86, []api.AcceleratorVendor{api.VendorNVIDIA}, []string{"x86-nvidia"}},
		{api.CPUArchARM, []api.AcceleratorVendor{api.VendorAscend}, []string{"arm-ascend"}},
		{api.CPUArchARM, []api.AcceleratorVendor{api.VendorIluvatar}, []string{"arm-iluvatar"}},
		{api.CPUArchC86, []api.AcceleratorVendor{api.VendorHygon}, []string{"c86-hygon"}},
		{api.CPUArchC86, []api.AcceleratorVendor{api.VendorKunlunxin}, []string{"c86-kunlunxin"}},
		{api.CPUArchC86, []api.AcceleratorVendor{api.VendorIluvatar}, []string{"c86-iluvatar"}},
		{api.CPUArchC86, []api.AcceleratorVendor{api.VendorMetaX}, []string{"c86-metax"}},
		{api.CPUArchC86, []api.AcceleratorVendor{api.VendorHygon, api.VendorMetaX}, []string{"c86-hygon", "c86-metax"}},
	}

	for _, tc := range cases {
		var devs []api.AcceleratorDevice
		for _, v := range tc.vendors {
			devs = append(devs, api.AcceleratorDevice{Vendor: v, Count: 2})
		}
		matched := cfg.MatchProfiles(api.NodeHardwareReport{
			NodeName: "n1",
			Arch:     tc.arch,
			Devices:  devs,
		})
		var names []string
		for _, p := range matched {
			names = append(names, p.Name)
		}
		if !reflect.DeepEqual(names, tc.want) {
			t.Fatalf("arch=%s vendors=%v: want %v, got %v", tc.arch, tc.vendors, tc.want, names)
		}
	}
}

func TestRendererAndSyncManagedDaemonSet(t *testing.T) {
	cfg := DefaultDeviceStackConfig("kube-system", "", "nvidia")

	// Verify x86-nvidia reuses passthrough builder with vGPU exclusion + profile nodeSelector.
	var nvidiaProfile, hygonProfile DeviceProfileSpec
	for _, p := range cfg.Profiles {
		if p.Name == "x86-nvidia" {
			nvidiaProfile = p
		}
		if p.Name == "c86-hygon" {
			hygonProfile = p
		}
	}

	nvDS := BuildComponentDaemonSet(nvidiaProfile.Name, nvidiaProfile.Components[0], "kube-system")
	if nvDS.Name != manifests.PassthroughDaemonSetName {
		t.Fatalf("expected canonical nvidia DS name, got %q", nvDS.Name)
	}
	if nvDS.Spec.Template.Spec.NodeSelector[api.ProfileLabelKey("x86-nvidia")] != "true" {
		t.Fatalf("expected x86-nvidia profile nodeSelector, got %+v", nvDS.Spec.Template.Spec.NodeSelector)
	}
	if manifests.EnsureExcludeVGPUNodesAffinity(nvDS) {
		t.Fatalf("expected nvidia DS to already have vGPU exclusion affinity")
	}

	// Verify c86-hygon generic rendering + hot image update sync.
	hyDS := BuildComponentDaemonSet(hygonProfile.Name, hygonProfile.Components[0], "kube-system")
	if hyDS.Name != "hygon-dcu-device-plugin" || !manifests.IsManagedByMaas(hyDS) {
		t.Fatalf("unexpected hygon DS: name=%q managed=%v", hyDS.Name, manifests.IsManagedByMaas(hyDS))
	}
	if hyDS.Spec.Template.Spec.NodeSelector[api.ProfileLabelKey("c86-hygon")] != "true" {
		t.Fatalf("expected c86-hygon profile nodeSelector, got %+v", hyDS.Spec.Template.Spec.NodeSelector)
	}

	updatedComp := hygonProfile.Components[0]
	updatedComp.Image = "registry.internal/hygon/dcu-device-plugin:v2.0.0"
	desired := BuildComponentDaemonSet(hygonProfile.Name, updatedComp, "kube-system")

	if !SyncManagedDaemonSet(hyDS, desired) {
		t.Fatalf("expected SyncManagedDaemonSet to detect image update")
	}
	if hyDS.Spec.Template.Spec.Containers[0].Image != "registry.internal/hygon/dcu-device-plugin:v2.0.0" {
		t.Fatalf("expected updated image, got %q", hyDS.Spec.Template.Spec.Containers[0].Image)
	}
	if SyncManagedDaemonSet(hyDS, desired) {
		t.Fatalf("expected second SyncManagedDaemonSet to be idempotent no-op")
	}
}
