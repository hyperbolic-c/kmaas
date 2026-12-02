package api

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"
)

func TestSwitchRequestValidateAndDefaults(t *testing.T) {
	tests := []struct {
		name    string
		req     SwitchRequest
		wantErr string
		check   func(t *testing.T, r SwitchRequest)
	}{
		{
			name: "valid minimal vgpu switch applies defaults",
			req: SwitchRequest{
				NodeName:   "gpu-node-1",
				TargetMode: GPUModeVGPU,
			},
			check: func(t *testing.T, r SwitchRequest) {
				if r.EffectiveUninstallStrategy() != UninstallStrategyNodeScoped {
					t.Fatalf("expected default uninstall strategy %q, got %q", UninstallStrategyNodeScoped, r.EffectiveUninstallStrategy())
				}
				if !r.ShouldCordonDuringSwitch() {
					t.Fatalf("expected CordonDuringSwitch default true")
				}
				cfg := r.EffectiveVGPUConfig()
				if cfg.OperatingMode != "hami-core" {
					t.Fatalf("expected default operating mode hami-core, got %q", cfg.OperatingMode)
				}
				if cfg.DeviceSplitCount != 10 {
					t.Fatalf("expected default device split count 10, got %d", cfg.DeviceSplitCount)
				}
				if cfg.DeviceMemoryScaling != 1.0 {
					t.Fatalf("expected default memory scaling 1.0, got %v", cfg.DeviceMemoryScaling)
				}
				if cfg.DeviceCoreScaling != 1.0 {
					t.Fatalf("expected default core scaling 1.0, got %v", cfg.DeviceCoreScaling)
				}
				if cfg.MIGStrategy != "none" {
					t.Fatalf("expected default mig strategy none, got %q", cfg.MIGStrategy)
				}
			},
		},
		{
			name: "valid delete-daemonset strategy and custom vgpu config",
			req: SwitchRequest{
				NodeName:           "gpu-node-2",
				TargetMode:         GPUModeVGPU,
				UninstallStrategy:  UninstallStrategyDeleteDaemonSet,
				CordonDuringSwitch: boolPtr(false),
				VGPUConfig: &VGPUConfig{
					OperatingMode:       "mig",
					DeviceSplitCount:    8,
					DeviceMemoryScaling: 1.5,
					DeviceCoreScaling:   1.0,
					MIGStrategy:         "mixed",
				},
			},
			check: func(t *testing.T, r SwitchRequest) {
				if r.EffectiveUninstallStrategy() != UninstallStrategyDeleteDaemonSet {
					t.Fatalf("expected delete-daemonset strategy, got %q", r.EffectiveUninstallStrategy())
				}
				if r.ShouldCordonDuringSwitch() {
					t.Fatalf("expected CordonDuringSwitch false")
				}
				cfg := r.EffectiveVGPUConfig()
				if cfg.DeviceSplitCount != 8 || cfg.DeviceMemoryScaling != 1.5 || cfg.MIGStrategy != "mixed" {
					t.Fatalf("unexpected custom vgpu config: %+v", cfg)
				}
			},
		},
		{
			name:    "missing node name rejected",
			req:     SwitchRequest{TargetMode: GPUModeVGPU},
			wantErr: "nodeName",
		},
		{
			name:    "switching back to passthrough rejected as unsupported",
			req:     SwitchRequest{NodeName: "gpu-node-1", TargetMode: GPUModePassthrough},
			wantErr: "only switching to vgpu",
		},
		{
			name:    "invalid target mode rejected",
			req:     SwitchRequest{NodeName: "gpu-node-1", TargetMode: GPUMode("invalid")},
			wantErr: "targetMode",
		},
		{
			name:    "invalid uninstall strategy rejected",
			req:     SwitchRequest{NodeName: "gpu-node-1", TargetMode: GPUModeVGPU, UninstallStrategy: UninstallStrategy("unknown")},
			wantErr: "uninstallStrategy",
		},
		{
			name:    "invalid vgpu operating mode rejected",
			req:     SwitchRequest{NodeName: "gpu-node-1", TargetMode: GPUModeVGPU, VGPUConfig: &VGPUConfig{OperatingMode: "bad-mode"}},
			wantErr: "operatingMode",
		},
		{
			name:    "invalid mig strategy rejected",
			req:     SwitchRequest{NodeName: "gpu-node-1", TargetMode: GPUModeVGPU, VGPUConfig: &VGPUConfig{MIGStrategy: "invalid-mig"}},
			wantErr: "migStrategy",
		},
		{
			name:    "negative device split count rejected",
			req:     SwitchRequest{NodeName: "gpu-node-1", TargetMode: GPUModeVGPU, VGPUConfig: &VGPUConfig{DeviceSplitCount: -1}},
			wantErr: "deviceSplitCount",
		},
		{
			name:    "NaN memory scaling rejected",
			req:     SwitchRequest{NodeName: "gpu-node-1", TargetMode: GPUModeVGPU, VGPUConfig: &VGPUConfig{DeviceMemoryScaling: math.NaN()}},
			wantErr: "deviceMemoryScaling",
		},
		{
			name:    "Inf core scaling rejected",
			req:     SwitchRequest{NodeName: "gpu-node-1", TargetMode: GPUModeVGPU, VGPUConfig: &VGPUConfig{DeviceCoreScaling: math.Inf(1)}},
			wantErr: "deviceCoreScaling",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.req.Validate()
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tc.wantErr)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("expected error containing %q, got %q", tc.wantErr, err.Error())
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected validation error: %v", err)
			}
			if tc.check != nil {
				tc.check(t, tc.req)
			}
		})
	}
}

func TestSwitchStatusJSONRoundTripAndPhaseValidation(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	status := SwitchStatus{
		TaskID:        "task-123",
		ClusterID:     "cluster-a",
		NodeName:      "gpu-node-1",
		CurrentMode:   GPUModePassthrough,
		TargetMode:    GPUModeVGPU,
		Phase:         PhaseTerminated,
		Reason:        ReasonGPUInUse,
		Message:       "GPU is currently occupied by active pods",
		OccupyingPods: []string{"default/train-job-0"},
		UpdatedAt:     now,
	}

	raw, err := json.Marshal(status)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	var got SwitchStatus
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if got.TaskID != status.TaskID || got.Phase != status.Phase || got.Reason != status.Reason {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", got, status)
	}
	if !got.Phase.IsValid() || !got.Phase.IsTerminal() {
		t.Fatalf("expected PhaseTerminated to be valid and terminal")
	}
	if SwitchPhase("BogusPhase").IsValid() {
		t.Fatalf("expected BogusPhase to be invalid")
	}
	if PhaseUninstallingOldPlugin.IsTerminal() {
		t.Fatalf("expected PhaseUninstallingOldPlugin not to be terminal")
	}
}

func TestClusterRegistrationValidate(t *testing.T) {
	valid := ClusterRegistration{
		ClusterID:  "cluster-gpu-1",
		ManagerURL: "https://10.0.0.10:8081",
		AuthToken:  "secret-token",
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid cluster registration, got %v", err)
	}

	invalidCases := []ClusterRegistration{
		{ManagerURL: "http://10.0.0.10:8081"},
		{ClusterID: "c1"},
		{ClusterID: "c1", ManagerURL: "not-a-url"},
		{ClusterID: "c1", ManagerURL: "http://user:pass@10.0.0.10:8081"},
		{ClusterID: "c1", ManagerURL: "http://10.0.0.10:8081?foo=bar"},
		{ClusterID: "c1", ManagerURL: "http://10.0.0.10:8081#frag"},
	}
	for i, c := range invalidCases {
		if err := c.Validate(); err == nil {
			t.Fatalf("case %d: expected validation error for %+v", i, c)
		}
	}
}

func boolPtr(v bool) *bool { return &v }

func TestPluginUpgradeSpecValidateAndDefaults(t *testing.T) {
	validDefault := PluginUpgradeSpec{
		Image: "docker.io/projecthami/volcano-vgpu-device-plugin:v1.13.0",
	}
	if err := validDefault.Validate(); err != nil {
		t.Fatalf("expected valid default spec, got %v", err)
	}
	if validDefault.EffectiveStrategy() != PluginUpgradeStrategyRolling {
		t.Fatalf("expected default strategy %q, got %q", PluginUpgradeStrategyRolling, validDefault.EffectiveStrategy())
	}
	if validDefault.EffectiveMaxUnavailable() != 1 {
		t.Fatalf("expected default maxUnavailable 1, got %d", validDefault.EffectiveMaxUnavailable())
	}

	validOnDelete := PluginUpgradeSpec{
		Image:          "docker.io/projecthami/volcano-vgpu-device-plugin:v2.0.0",
		Strategy:       PluginUpgradeStrategyOnDeleteIdle,
		MaxUnavailable: 2,
	}
	if err := validOnDelete.Validate(); err != nil {
		t.Fatalf("expected valid on-delete-idle spec, got %v", err)
	}
	if validOnDelete.EffectiveStrategy() != PluginUpgradeStrategyOnDeleteIdle || validOnDelete.EffectiveMaxUnavailable() != 2 {
		t.Fatalf("unexpected effective values: strategy=%q maxUnavail=%d", validOnDelete.EffectiveStrategy(), validOnDelete.EffectiveMaxUnavailable())
	}

	invalidCases := []PluginUpgradeSpec{
		{Image: ""},
		{Image: "repo/img:v1", Strategy: PluginUpgradeStrategy("bad")},
		{Image: "repo/img:v1", MaxUnavailable: -1},
	}
	for i, tc := range invalidCases {
		if err := tc.Validate(); err == nil {
			t.Fatalf("case %d: expected validation error for %+v", i, tc)
		}
	}

	if !PluginPhaseUpToDate.IsValid() || !PluginPhaseWaitingForIdleNodes.IsValid() {
		t.Fatalf("expected plugin upgrade phases valid")
	}
	if PluginUpgradePhase("Unknown").IsValid() {
		t.Fatalf("expected unknown plugin phase invalid")
	}
}

func TestPassthroughBootstrapPhaseAndStatusJSON(t *testing.T) {
	validPhases := []PassthroughBootstrapPhase{
		PassthroughPhasePending,
		PassthroughPhaseInstalling,
		PassthroughPhaseReady,
		PassthroughPhaseAlreadyPresent,
		PassthroughPhaseSkipped,
		PassthroughPhaseDisabled,
		PassthroughPhaseFailed,
	}
	for _, p := range validPhases {
		if !p.IsValid() {
			t.Fatalf("expected phase %q to be valid", p)
		}
	}
	if PassthroughBootstrapPhase("Bogus").IsValid() {
		t.Fatalf("expected bogus passthrough phase invalid")
	}

	if !PassthroughPhaseReady.IsSettled() || !PassthroughPhaseAlreadyPresent.IsSettled() ||
		!PassthroughPhaseSkipped.IsSettled() || !PassthroughPhaseDisabled.IsSettled() {
		t.Fatalf("expected Ready/AlreadyPresent/Skipped/Disabled to be settled")
	}
	if PassthroughPhasePending.IsSettled() || PassthroughPhaseInstalling.IsSettled() || PassthroughPhaseFailed.IsSettled() {
		t.Fatalf("expected Pending/Installing/Failed not to be settled")
	}

	now := time.Now().UTC().Truncate(time.Second)
	st := PassthroughBootstrapStatus{
		ClusterID:     "gpu-cluster-1",
		DaemonSetName: "nvidia-device-plugin-daemonset",
		Namespace:     "kube-system",
		Image:         "nvcr.io/nvidia/k8s-device-plugin:v0.17.0",
		ManagedByMaas: true,
		Phase:         PassthroughPhaseReady,
		Reason:        ReasonPassthroughInstalled,
		DesiredNodes:  2,
		ReadyNodes:    2,
		Message:       "default nvidia passthrough device plugin is ready",
		UpdatedAt:     now,
	}
	raw, err := json.Marshal(st)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	var got PassthroughBootstrapStatus
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if got.ClusterID != st.ClusterID || got.Phase != st.Phase || !got.ManagedByMaas || got.ReadyNodes != 2 {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", got, st)
	}
}
