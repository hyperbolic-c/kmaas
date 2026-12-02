package manifests

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/sangfor/maas/pkg/api"
)

func TestUpsertNodeConfigJSON(t *testing.T) {
	cfg1 := api.VGPUConfig{
		OperatingMode:       "hami-core",
		DeviceSplitCount:    10,
		DeviceMemoryScaling: 1.5,
		DeviceCoreScaling:   1.0,
		MIGStrategy:         "none",
	}

	out1, err := UpsertNodeConfigJSON("", "gpu-node-1", cfg1)
	if err != nil {
		t.Fatalf("UpsertNodeConfigJSON on empty failed: %v", err)
	}

	// Add a second node and verify the first node is preserved.
	cfg2 := api.VGPUConfig{
		OperatingMode:       "hami-core",
		DeviceSplitCount:    8,
		DeviceMemoryScaling: 1.0,
		DeviceCoreScaling:   1.0,
		MIGStrategy:         "none",
	}
	out2, err := UpsertNodeConfigJSON(out1, "gpu-node-2", cfg2)
	if err != nil {
		t.Fatalf("UpsertNodeConfigJSON second node failed: %v", err)
	}

	// Update first node and verify count stays 2 with updated value.
	cfg1Updated := cfg1
	cfg1Updated.DeviceSplitCount = 12
	out3, err := UpsertNodeConfigJSON(out2, "gpu-node-1", cfg1Updated)
	if err != nil {
		t.Fatalf("UpsertNodeConfigJSON update failed: %v", err)
	}

	var parsed VolcanoNodeConfigFile
	if err := json.Unmarshal([]byte(out3), &parsed); err != nil {
		t.Fatalf("unmarshal output failed: %v", err)
	}
	if len(parsed.NodeConfig) != 2 {
		t.Fatalf("expected 2 node entries, got %d: %+v", len(parsed.NodeConfig), parsed.NodeConfig)
	}
	if parsed.NodeConfig[0].Name != "gpu-node-1" || parsed.NodeConfig[0].DeviceSplitCount != 12 {
		t.Fatalf("unexpected entry 0: %+v", parsed.NodeConfig[0])
	}
	if parsed.NodeConfig[1].Name != "gpu-node-2" || parsed.NodeConfig[1].DeviceSplitCount != 8 {
		t.Fatalf("unexpected entry 1: %+v", parsed.NodeConfig[1])
	}
}

func TestBuildVolcanoResources(t *testing.T) {
	ns := DefaultPluginNamespace
	deviceCM := BuildVolcanoDeviceConfigMap(ns)
	if deviceCM.Name != VolcanoDeviceConfigMapName || deviceCM.Namespace != ns {
		t.Fatalf("unexpected device configmap meta: %s/%s", deviceCM.Namespace, deviceCM.Name)
	}
	if !strings.Contains(deviceCM.Data["device-config.yaml"], "volcano.sh/vgpu-number") ||
		!strings.Contains(deviceCM.Data["device-config.yaml"], "knownMigGeometries") {
		t.Fatalf("device-config.yaml missing volcano.sh/vgpu-number or knownMigGeometries")
	}

	sa := BuildVolcanoServiceAccount(ns)
	cr := BuildVolcanoClusterRole()
	crb := BuildVolcanoClusterRoleBinding(ns)
	if sa.Name != VolcanoServiceAccountName || cr.Name != VolcanoClusterRoleName || crb.Name != VolcanoClusterRoleBindingName {
		t.Fatalf("unexpected RBAC names: sa=%s cr=%s crb=%s", sa.Name, cr.Name, crb.Name)
	}

	ds := BuildVolcanoDaemonSet("custom-ns", "", "nvidia")
	if ds.Name != VolcanoDaemonSetName || ds.Namespace != "custom-ns" {
		t.Fatalf("unexpected daemonset meta: %s/%s", ds.Namespace, ds.Name)
	}
	if ds.Spec.Template.Spec.RuntimeClassName == nil || *ds.Spec.Template.Spec.RuntimeClassName != "nvidia" {
		t.Fatalf("expected runtimeClassName=nvidia, got %v", ds.Spec.Template.Spec.RuntimeClassName)
	}
	if ds.Spec.Template.Spec.Containers[0].SecurityContext == ds.Spec.Template.Spec.Containers[1].SecurityContext {
		t.Fatalf("containers must not share the same SecurityContext pointer")
	}
	foundConfigNS := false
	for _, env := range ds.Spec.Template.Spec.Containers[0].Env {
		if env.Name == "DEVICE_CONFIG_NAMESPACE" && env.Value == "custom-ns" {
			foundConfigNS = true
		}
	}
	if !foundConfigNS {
		t.Fatalf("expected DEVICE_CONFIG_NAMESPACE=custom-ns env var on volcano-device-plugin container")
	}

	// Preserve existing filterdevices when re-upserting a node entry.
	existingWithFilter := `{"nodeconfig":[{"name":"node-a","operatingmode":"hami-core","devicememoryscaling":1,"devicesplitcount":10,"migstrategy":"none","filterdevices":{"uuid":["GPU-123"],"index":[1]}}]}`
	mergedFilter, err := UpsertNodeConfigJSON(existingWithFilter, "node-a", api.VGPUConfig{
		OperatingMode: "hami-core", DeviceSplitCount: 8, DeviceMemoryScaling: 1.5, MIGStrategy: "none",
	})
	if err != nil {
		t.Fatalf("UpsertNodeConfigJSON preserving filterdevices failed: %v", err)
	}
	var parsedFilter VolcanoNodeConfigFile
	_ = json.Unmarshal([]byte(mergedFilter), &parsedFilter)
	if len(parsedFilter.NodeConfig[0].FilterDevices.UUID) != 1 || parsedFilter.NodeConfig[0].FilterDevices.UUID[0] != "GPU-123" {
		t.Fatalf("expected filterdevices UUID preserved, got %+v", parsedFilter.NodeConfig[0].FilterDevices)
	}
	if len(parsedFilter.NodeConfig[0].FilterDevices.Index) != 1 || parsedFilter.NodeConfig[0].FilterDevices.Index[0] != 1 {
		t.Fatalf("expected filterdevices Index preserved, got %+v", parsedFilter.NodeConfig[0].FilterDevices)
	}
	if got := ds.Spec.Template.Spec.NodeSelector[api.NodeGPUModeLabel]; got != string(api.GPUModeVGPU) {
		t.Fatalf("expected daemonset nodeSelector %s=%s, got %q", api.NodeGPUModeLabel, api.GPUModeVGPU, got)
	}
	if len(ds.Spec.Template.Spec.Containers) != 2 {
		t.Fatalf("expected 2 containers (plugin + monitor), got %d", len(ds.Spec.Template.Spec.Containers))
	}
	if ds.Spec.Template.Spec.Containers[0].Image != DefaultVolcanoImage {
		t.Fatalf("expected default image %s, got %s", DefaultVolcanoImage, ds.Spec.Template.Spec.Containers[0].Image)
	}

	// BuildVolcanoNodeConfigMap create + update preserving existing entries.
	cmCreated, err := BuildVolcanoNodeConfigMap(ns, nil, "node-a", api.VGPUConfig{
		OperatingMode: "hami-core", DeviceSplitCount: 10, DeviceMemoryScaling: 1.0, MIGStrategy: "none",
	})
	if err != nil {
		t.Fatalf("create node configmap failed: %v", err)
	}
	cmUpdated, err := BuildVolcanoNodeConfigMap(ns, cmCreated, "node-b", api.VGPUConfig{
		OperatingMode: "hami-core", DeviceSplitCount: 6, DeviceMemoryScaling: 1.2, MIGStrategy: "none",
	})
	if err != nil {
		t.Fatalf("update node configmap failed: %v", err)
	}
	if !strings.Contains(cmUpdated.Data["config.json"], "node-a") || !strings.Contains(cmUpdated.Data["config.json"], "node-b") {
		t.Fatalf("expected both node-a and node-b in config.json: %s", cmUpdated.Data["config.json"])
	}

	// Invalid existing JSON returns error.
	if _, err := UpsertNodeConfigJSON("{bad-json", "node-a", api.VGPUConfig{}); err == nil {
		t.Fatalf("expected error on invalid existing JSON")
	}
}

func TestEnsureVolcanoSchedulingGuard(t *testing.T) {
	t.Run("adds nodeAffinity excluding passthrough and switching on unlabeled DS and is idempotent", func(t *testing.T) {
		ds := BuildVolcanoDaemonSet(DefaultPluginNamespace, "")
		ds.Spec.Template.Spec.NodeSelector = nil

		if !EnsureVolcanoSchedulingGuard(ds) {
			t.Fatalf("expected changed=true on first call")
		}
		if EnsureVolcanoSchedulingGuard(ds) {
			t.Fatalf("expected changed=false on second call")
		}
		terms := ds.Spec.Template.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
		if len(terms) != 1 || len(terms[0].MatchExpressions) != 1 || terms[0].MatchExpressions[0].Key != api.NodeGPUModeLabel {
			t.Fatalf("unexpected affinity terms: %+v", terms)
		}
	})

	t.Run("fixes mismatched nodeSelector value when label already present", func(t *testing.T) {
		ds := BuildVolcanoDaemonSet(DefaultPluginNamespace, "")
		ds.Spec.Template.Spec.NodeSelector[api.NodeGPUModeLabel] = string(api.GPUModeSwitching)

		if !EnsureVolcanoSchedulingGuard(ds) {
			t.Fatalf("expected changed=true when nodeSelector value was switching")
		}
		if ds.Spec.Template.Spec.NodeSelector[api.NodeGPUModeLabel] != string(api.GPUModeVGPU) {
			t.Fatalf("expected nodeSelector fixed to vgpu")
		}
		if EnsureVolcanoSchedulingGuard(ds) {
			t.Fatalf("expected idempotent second call")
		}
	})
}

func TestAtomicPostStartAndSyncVolcanoDaemonSet(t *testing.T) {
	ds := BuildVolcanoDaemonSet("kube-system", "repo/volcano:v1.12.0", "nvidia")

	// Verify atomic postStart command (temp copy + mv -f, never in-place cp -f overwrite).
	postCmd := ds.Spec.Template.Spec.Containers[0].Lifecycle.PostStart.Exec.Command
	if len(postCmd) != 3 || !strings.Contains(postCmd[2], "mv -f") || strings.Contains(postCmd[2], "cp -f /k8s-vgpu") {
		t.Fatalf("expected atomic rename in postStart to protect running vLLM processes, got %v", postCmd)
	}
	if ds.Spec.UpdateStrategy.RollingUpdate == nil || ds.Spec.UpdateStrategy.RollingUpdate.MaxUnavailable.IntVal != 1 {
		t.Fatalf("expected default RollingUpdate maxUnavailable=1, got %+v", ds.Spec.UpdateStrategy)
	}

	// Preserve custom nodeSelector and runtimeClassName across image & config upgrades.
	ds.Spec.Template.Spec.NodeSelector["custom-pool"] = "vllm"
	newHash := DeviceConfigHash(BuildVolcanoDeviceConfigMap("kube-system"))

	changed := SyncVolcanoDaemonSet(ds, "kube-system", "repo/volcano:v1.13.0", newHash, api.PluginUpgradeStrategyRolling, 1)
	if !changed {
		t.Fatalf("expected changed=true on image update")
	}
	if ds.Spec.Template.Spec.Containers[0].Image != "repo/volcano:v1.13.0" || ds.Spec.Template.Spec.Containers[1].Image != "repo/volcano:v1.13.0" {
		t.Fatalf("expected both containers updated to v1.13.0")
	}
	if ds.Spec.Template.Spec.NodeSelector["custom-pool"] != "vllm" {
		t.Fatalf("custom nodeSelector must be preserved across sync")
	}
	if ds.Spec.Template.Spec.RuntimeClassName == nil || *ds.Spec.Template.Spec.RuntimeClassName != "nvidia" {
		t.Fatalf("runtimeClassName must be preserved across sync")
	}
	if ds.Spec.Template.Annotations[AnnotationDeviceConfigHash] != newHash {
		t.Fatalf("expected device-config hash annotation %q, got %q", newHash, ds.Spec.Template.Annotations[AnnotationDeviceConfigHash])
	}

	// Idempotent second call must return false.
	if SyncVolcanoDaemonSet(ds, "kube-system", "repo/volcano:v1.13.0", newHash, api.PluginUpgradeStrategyRolling, 1) {
		t.Fatalf("expected changed=false on idempotent sync")
	}

	// Switching strategy to on-delete-idle sets OnDelete update strategy.
	if !SyncVolcanoDaemonSet(ds, "kube-system", "repo/volcano:v1.13.0", newHash, api.PluginUpgradeStrategyOnDeleteIdle, 1) {
		t.Fatalf("expected changed=true when switching strategy to on-delete-idle")
	}
	if ds.Spec.UpdateStrategy.Type != "OnDelete" || ds.Spec.UpdateStrategy.RollingUpdate != nil {
		t.Fatalf("expected OnDelete update strategy, got %+v", ds.Spec.UpdateStrategy)
	}
	if SyncVolcanoDaemonSet(ds, "kube-system", "repo/volcano:v1.13.0", newHash, api.PluginUpgradeStrategyOnDeleteIdle, 1) {
		t.Fatalf("expected idempotent OnDelete sync")
	}
}
