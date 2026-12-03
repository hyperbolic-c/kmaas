package devicestack

import (
	"reflect"
	"strings"
	"testing"

	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	corev1 "k8s.io/api/core/v1"
)

func TestDefaultConfigMapRoundTripAndMatching(t *testing.T) {
	cm, err := BuildDefaultConfigMap("", "", "", "", "nvidia")
	if err != nil {
		t.Fatalf("BuildDefaultConfigMap failed: %v", err)
	}
	if cm.Name != DefaultConfigMapName || cm.Namespace != DefaultConfigMapNamespace {
		t.Fatalf("unexpected CM meta: %s/%s", cm.Namespace, cm.Name)
	}

	cfg, hash, err := ParseConfigMap(cm, manifests.DefaultPluginNamespace)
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

func TestConfigValidationGuards(t *testing.T) {
	// H9: Duplicate (namespace, resourceName) across two profiles must be rejected.
	dupDSCfg := DeviceStackConfig{
		Version: "v1",
		Profiles: []DeviceProfileSpec{
			{
				Name:       "p1",
				Match:      ProfileMatch{Arch: api.CPUArchC86, Vendor: api.VendorHygon},
				Components: []ComponentSpec{{Name: "c1", ResourceName: "shared-ds", Image: "repo/img:v1"}},
			},
			{
				Name:       "p2",
				Match:      ProfileMatch{Arch: api.CPUArchC86, Vendor: api.VendorMetaX},
				Components: []ComponentSpec{{Name: "c2", ResourceName: "shared-ds", Image: "repo/img:v2"}},
			},
		},
	}
	if err := dupDSCfg.Validate("kube-system"); err == nil || !strings.Contains(err.Error(), "duplicate managed resource") {
		t.Fatalf("expected duplicate managed resource error, got %v", err)
	}

	// H9: Reserved volcano-device-plugin name must be rejected.
	volcanoHijack := DeviceStackConfig{
		Version: "v1",
		Profiles: []DeviceProfileSpec{
			{
				Name:       "p1",
				Match:      ProfileMatch{Arch: api.CPUArchC86, Vendor: api.VendorHygon},
				Components: []ComponentSpec{{Name: "v", ResourceName: manifests.VolcanoDaemonSetName, Image: "evil/img:v1"}},
			},
		},
	}
	if err := volcanoHijack.Validate("kube-system"); err == nil || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("expected reserved resourceName error for volcano-device-plugin, got %v", err)
	}

	// H10: Cross-namespace component outside allowedPluginNamespace must be rejected.
	crossNS := DeviceStackConfig{
		Version: "v1",
		Profiles: []DeviceProfileSpec{
			{
				Name:       "p1",
				Match:      ProfileMatch{Arch: api.CPUArchC86, Vendor: api.VendorHygon},
				Components: []ComponentSpec{{Name: "c1", Namespace: "default", Image: "repo/img:v1"}},
			},
		},
	}
	if err := crossNS.Validate("kube-system"); err == nil || !strings.Contains(err.Error(), "outside allowed plugin namespace") {
		t.Fatalf("expected namespace boundary error, got %v", err)
	}

	// M6: Profile name > 55 chars must be rejected.
	longProfile := DeviceStackConfig{
		Version: "v1",
		Profiles: []DeviceProfileSpec{
			{
				Name:       strings.Repeat("a", 56),
				Match:      ProfileMatch{Arch: api.CPUArchC86, Vendor: api.VendorHygon},
				Components: []ComponentSpec{{Name: "c1", Image: "repo/img:v1"}},
			},
		},
	}
	if err := longProfile.Validate("kube-system"); err == nil || !strings.Contains(err.Error(), "maximum length") {
		t.Fatalf("expected profile length error, got %v", err)
	}
}

func TestRendererAscendRBACAndZeroChurnSync(t *testing.T) {
	cfg := DefaultDeviceStackConfig("kube-system", "", "nvidia")

	var nvidiaProfile, ascendProfile, hygonProfile DeviceProfileSpec
	for _, p := range cfg.Profiles {
		switch p.Name {
		case "x86-nvidia":
			nvidiaProfile = p
		case "arm-ascend":
			ascendProfile = p
		case "c86-hygon":
			hygonProfile = p
		}
	}

	// H1: Canonical NVIDIA DS must NOT narrow NodeSelector to profile-x86-nvidia=true.
	nvDS := BuildComponentDaemonSet(nvidiaProfile.Name, nvidiaProfile.Components[0], "kube-system", nil, false)
	if nvDS.Name != manifests.PassthroughDaemonSetName {
		t.Fatalf("expected canonical nvidia DS name, got %q", nvDS.Name)
	}
	if _, narrowed := nvDS.Spec.Template.Spec.NodeSelector[api.ProfileLabelKey("x86-nvidia")]; narrowed {
		t.Fatalf("canonical nvidia DS must not narrow NodeSelector to profile-x86-nvidia=true")
	}
	if manifests.EnsureExcludeVGPUNodesAffinity(nvDS) {
		t.Fatalf("expected nvidia DS to already have vGPU exclusion affinity")
	}

	// H7: Ascend v6.0.0 must automount SA token and build minimal RBAC.
	ascComp := ascendProfile.Components[0]
	ascSA := BuildComponentServiceAccount(ascendProfile.Name, ascComp, "kube-system")
	if ascSA.AutomountServiceAccountToken == nil || !*ascSA.AutomountServiceAccountToken {
		t.Fatalf("expected Ascend SA AutomountServiceAccountToken=true")
	}
	ascCR := BuildComponentClusterRole(ascendProfile.Name, ascComp)
	ascCRB := BuildComponentClusterRoleBinding(ascendProfile.Name, ascComp, "kube-system")
	if len(ascCR.Rules) == 0 || ascCRB.RoleRef.Name != ascCR.Name {
		t.Fatalf("unexpected Ascend RBAC: cr=%+v crb=%+v", ascCR, ascCRB)
	}

	// M3: API-server defaulted fields on existing DS must NOT trigger spurious Update churn.
	hyDS := BuildComponentDaemonSet(hygonProfile.Name, hygonProfile.Components[0], "kube-system", nil, false)
	apiDefaulted := hyDS.DeepCopy()
	apiDefaulted.Spec.Template.Spec.Containers[0].ImagePullPolicy = corev1.PullIfNotPresent
	apiDefaulted.Spec.Template.Spec.Containers[0].TerminationMessagePath = "/dev/termination-log"
	apiDefaulted.Spec.Template.Spec.Containers[0].TerminationMessagePolicy = corev1.TerminationMessageReadFile
	if SyncManagedDaemonSet(apiDefaulted, hyDS) {
		t.Fatalf("expected zero-churn SyncManagedDaemonSet=false when only API-server defaults differ")
	}

	// M1: Updating image + mutable PodLabels must update DS while keeping immutable selector intact.
	updatedComp := hygonProfile.Components[0]
	updatedComp.Image = "registry.internal/hygon/dcu-device-plugin:v2.0.0"
	updatedComp.PodLabels = map[string]string{"custom-tier": "v2"}
	desired := BuildComponentDaemonSet(hygonProfile.Name, updatedComp, "kube-system", nil, false)
	if !SyncManagedDaemonSet(apiDefaulted, desired) {
		t.Fatalf("expected SyncManagedDaemonSet to detect image + podLabel update")
	}
	if apiDefaulted.Spec.Template.Spec.Containers[0].Image != "registry.internal/hygon/dcu-device-plugin:v2.0.0" {
		t.Fatalf("expected updated image, got %q", apiDefaulted.Spec.Template.Spec.Containers[0].Image)
	}
	if apiDefaulted.Spec.Template.Labels["custom-tier"] != "v2" || apiDefaulted.Spec.Template.Labels["app.kubernetes.io/name"] != "hygon-dcu-device-plugin" {
		t.Fatalf("expected mutable podLabels synced while preserving selector label, got %+v", apiDefaulted.Spec.Template.Labels)
	}
	if SyncManagedDaemonSet(apiDefaulted, desired) {
		t.Fatalf("expected second SyncManagedDaemonSet to be idempotent no-op")
	}
}
