package controller

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sangfor/maas/pkg/api"
)

func TestServiceDispatchAndCallback(t *testing.T) {
	var receivedAuth string
	var receivedReq api.SwitchRequest

	managerMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/nodes/gpu-node-1/gpu-mode" {
			http.Error(w, "unexpected route", http.StatusNotFound)
			return
		}
		receivedAuth = r.Header.Get("Authorization")
		if err := json.NewDecoder(r.Body).Decode(&receivedReq); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(api.SwitchStatus{
			TaskID:     receivedReq.TaskID,
			ClusterID:  receivedReq.ClusterID,
			NodeName:   receivedReq.NodeName,
			TargetMode: receivedReq.TargetMode,
			Phase:      api.PhasePending,
		})
	}))
	defer managerMock.Close()

	store := NewMemoryStore()
	svc := NewService(store, NewHTTPDispatcher(managerMock.Client()))

	if err := svc.RegisterCluster(api.ClusterRegistration{
		ClusterID:  "cluster-gpu-1",
		ManagerURL: managerMock.URL,
		AuthToken:  "cluster-secret",
	}); err != nil {
		t.Fatalf("RegisterCluster failed: %v", err)
	}

	st, err := svc.SwitchNodeGPUMode(context.Background(), "cluster-gpu-1", api.SwitchRequest{
		NodeName:   "gpu-node-1",
		TargetMode: api.GPUModeVGPU,
	})
	if err != nil {
		t.Fatalf("SwitchNodeGPUMode failed: %v", err)
	}
	if st.Phase != api.PhasePending || st.TaskID == "" {
		t.Fatalf("unexpected dispatched status: %+v", st)
	}
	if receivedAuth != "Bearer cluster-secret" {
		t.Fatalf("expected Bearer cluster-secret, got %q", receivedAuth)
	}

	// Simulate callback from maas-manager updating terminal state.
	if err := svc.HandleCallback(api.SwitchStatus{
		TaskID:     st.TaskID,
		ClusterID:  "cluster-gpu-1",
		NodeName:   "gpu-node-1",
		TargetMode: api.GPUModeVGPU,
		Phase:      api.PhaseTerminated,
		Reason:     api.ReasonGPUInUse,
	}); err != nil {
		t.Fatalf("HandleCallback failed: %v", err)
	}

	got, ok := svc.GetNodeStatus("cluster-gpu-1", "gpu-node-1")
	if !ok || got.Phase != api.PhaseTerminated || got.Reason != api.ReasonGPUInUse {
		t.Fatalf("expected updated status Terminated/GPUInUse, got ok=%v %+v", ok, got)
	}
}

func TestServiceErrorsOnUnknownClusterOrManagerDown(t *testing.T) {
	svc := NewService(NewMemoryStore(), NewHTTPDispatcher(nil))

	_, err := svc.SwitchNodeGPUMode(context.Background(), "missing-cluster", api.SwitchRequest{
		NodeName:   "gpu-node-1",
		TargetMode: api.GPUModeVGPU,
	})
	if !errors.Is(err, ErrClusterNotFound) {
		t.Fatalf("expected ErrClusterNotFound, got %v", err)
	}

	// Register an unreachable manager and verify Failed status is recorded.
	_ = svc.RegisterCluster(api.ClusterRegistration{
		ClusterID:  "bad-cluster",
		ManagerURL: "http://127.0.0.1:1",
	})
	_, err = svc.SwitchNodeGPUMode(context.Background(), "bad-cluster", api.SwitchRequest{
		NodeName:   "gpu-node-1",
		TargetMode: api.GPUModeVGPU,
	})
	if err == nil {
		t.Fatalf("expected dispatch error for unreachable manager")
	}
	got, ok := svc.GetNodeStatus("bad-cluster", "gpu-node-1")
	if !ok || got.Phase != api.PhaseFailed || got.Reason != api.ReasonDispatchFailed {
		t.Fatalf("expected Failed/DispatchFailed recorded, got ok=%v %+v", ok, got)
	}
}
