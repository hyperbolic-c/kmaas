package api

import "testing"

func TestClusterDesiredStateValidateAndRevision(t *testing.T) {
	ds := ClusterDesiredState{
		ClusterID: "cluster-1",
		PassthroughBootstrap: &PassthroughBootstrapSpec{
			Enabled:      true,
			Image:        "nvcr.io/nvidia/k8s-device-plugin:v0.17.0",
			NodeSelector: map[string]string{"nvidia.com/gpu.present": "true"},
		},
		PluginUpgrade: &PluginUpgradeSpec{
			Image:    "docker.io/projecthami/volcano-vgpu-device-plugin:v1.13.0",
			Strategy: PluginUpgradeStrategyRolling,
		},
		NodeGPUModeTasks: []SwitchRequest{
			{TaskID: "task-1", NodeName: "node-b", TargetMode: GPUModeVGPU},
			{TaskID: "task-2", NodeName: "node-a", TargetMode: GPUModeVGPU},
		},
	}
	if err := ds.Validate("kube-system"); err != nil {
		t.Fatalf("unexpected validate error: %v", err)
	}

	rev1 := ds.ComputeRevision()
	// Reordering tasks must produce the exact same revision
	ds.NodeGPUModeTasks[0], ds.NodeGPUModeTasks[1] = ds.NodeGPUModeTasks[1], ds.NodeGPUModeTasks[0]
	rev2 := ds.ComputeRevision()
	if rev1 != rev2 || rev1 == "" {
		t.Fatalf("expected deterministic non-empty revision regardless of slice order, got %q vs %q", rev1, rev2)
	}

	// Duplicate node tasks must fail validation
	ds.NodeGPUModeTasks = append(ds.NodeGPUModeTasks, SwitchRequest{TaskID: "task-3", NodeName: "node-a", TargetMode: GPUModeVGPU})
	if err := ds.Validate(); err == nil {
		t.Fatal("expected duplicate node task validation error")
	}
}
