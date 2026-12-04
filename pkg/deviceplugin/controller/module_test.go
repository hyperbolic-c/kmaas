package controller_test

import (
	"context"
	"testing"
	"time"

	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/deviceplugin"
	"github.com/sangfor/maas/pkg/deviceplugin/adapter/memstore"
	dpcontroller "github.com/sangfor/maas/pkg/deviceplugin/controller"
)

func TestControllerModuleDesiredAndObservedLifecycle(t *testing.T) {
	ctx := context.Background()
	store := memstore.New()
	mod, err := dpcontroller.NewModule(dpcontroller.Options{
		DesiredStore:  store,
		ObservedStore: store,
		Logger:        deviceplugin.NopLogger{},
	})
	if err != nil {
		t.Fatalf("NewModule: %v", err)
	}

	const clusterID = "gpu-cluster-1"

	// 1. Set PassthroughBootstrap config.
	rev1, err := mod.SetPassthroughBootstrap(ctx, clusterID, api.PassthroughBootstrapSpec{
		Enabled: true,
		Image:   "nvcr.io/nvidia/k8s-device-plugin:v0.17.1",
	})
	if err != nil || rev1 == "" {
		t.Fatalf("SetPassthroughBootstrap: rev=%q err=%v", rev1, err)
	}

	// 2. Set DeviceStack config (valid & invalid).
	invalidCfg := api.DeviceStackConfig{
		Version: "v1",
		Profiles: []api.DeviceProfileSpec{
			{
				Name:  "bad-ns",
				Match: api.ProfileMatch{Arch: api.CPUArchC86, Vendor: api.VendorHygon},
				Components: []api.ComponentSpec{
					{Name: "dcu", Namespace: "evil-ns", Image: "img:v1"},
				},
			},
		},
	}
	if _, err := mod.SetDeviceStackConfig(ctx, clusterID, invalidCfg); err == nil {
		t.Fatal("expected out-of-namespace device stack config to be rejected")
	}

	validCfg := api.DeviceStackConfig{
		Version: "v1",
		Profiles: []api.DeviceProfileSpec{
			{
				Name:  "c86-hygon",
				Match: api.ProfileMatch{Arch: api.CPUArchC86, Vendor: api.VendorHygon},
				Components: []api.ComponentSpec{
					{Name: "hygon-dcu", ResourceName: "hygon-dcu-device-plugin", Image: "registry.hygon.cn/dcu:v2.0.0"},
				},
			},
		},
	}
	rev2, err := mod.SetDeviceStackConfig(ctx, clusterID, validCfg)
	if err != nil || rev2 == "" || rev2 == rev1 {
		t.Fatalf("SetDeviceStackConfig: rev1=%q rev2=%q err=%v", rev1, rev2, err)
	}

	// 3. Submit PluginUpgrade & NodeGPUModeSwitch.
	upgSt, err := mod.SetPluginUpgrade(ctx, clusterID, api.PluginUpgradeSpec{
		Image:    "docker.io/projecthami/volcano-vgpu-device-plugin:v1.13.0",
		Strategy: api.PluginUpgradeStrategyOnDeleteIdle,
	})
	if err != nil || upgSt.Phase != api.PluginPhaseUpgrading {
		t.Fatalf("SetPluginUpgrade: st=%+v err=%v", upgSt, err)
	}

	swSt, err := mod.SubmitNodeGPUModeSwitch(ctx, clusterID, api.SwitchRequest{
		NodeName:   "gpu-node-1",
		TargetMode: api.GPUModeVGPU,
	})
	if err != nil || swSt.TaskID == "" || swSt.Phase != api.PhasePending {
		t.Fatalf("SubmitNodeGPUModeSwitch: st=%+v err=%v", swSt, err)
	}

	// 4. Verify complete desired state snapshot contains all sections.
	desired, err := mod.GetClusterDesiredState(ctx, clusterID)
	if err != nil || desired == nil {
		t.Fatalf("GetClusterDesiredState: %+v err=%v", desired, err)
	}
	if desired.PassthroughBootstrap == nil || desired.PluginUpgrade == nil || desired.DeviceStack == nil || len(desired.NodeGPUModeTasks) != 1 {
		t.Fatalf("unexpected desired state snapshot: %+v", desired)
	}

	// 5. Record observed statuses & verify out-of-order protection.
	now := time.Now().UTC()
	if err := mod.RecordNodeSwitchStatus(ctx, api.SwitchStatus{
		TaskID:     swSt.TaskID,
		ClusterID:  clusterID,
		NodeName:   "gpu-node-1",
		TargetMode: api.GPUModeVGPU,
		Phase:      api.PhaseSucceeded,
		Reason:     api.ReasonSwitchSucceeded,
		UpdatedAt:  now,
	}); err != nil {
		t.Fatalf("RecordNodeSwitchStatus: %v", err)
	}
	// Stale regression must be ignored.
	_ = mod.RecordNodeSwitchStatus(ctx, api.SwitchStatus{
		TaskID:     swSt.TaskID,
		ClusterID:  clusterID,
		NodeName:   "gpu-node-1",
		TargetMode: api.GPUModeVGPU,
		Phase:      api.PhaseVerifying,
		UpdatedAt:  now.Add(time.Second),
	})
	gotSw, err := mod.GetNodeSwitchStatus(ctx, clusterID, "gpu-node-1")
	if err != nil || gotSw == nil || gotSw.Phase != api.PhaseSucceeded {
		t.Fatalf("expected Succeeded preserved against regression, got %+v err=%v", gotSw, err)
	}

	// 6. Record & query NodeDeviceStackStatus.
	if err := mod.RecordNodeDeviceStackStatus(ctx, api.NodeDeviceStackStatus{
		ClusterID:       clusterID,
		NodeName:        "c86-node-1",
		Phase:           "Ready",
		ProfilesSummary: "c86-hygon",
		UpdatedAt:       now,
	}); err != nil {
		t.Fatalf("RecordNodeDeviceStackStatus: %v", err)
	}
	stacks, err := mod.ListNodeDeviceStacks(ctx, clusterID)
	if err != nil || len(stacks) != 1 || stacks[0].NodeName != "c86-node-1" {
		t.Fatalf("unexpected device stacks: %+v err=%v", stacks, err)
	}
}
