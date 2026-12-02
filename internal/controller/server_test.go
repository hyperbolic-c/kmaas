package controller

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sangfor/maas/pkg/api"
)

func TestControllerServerEndpointsPerClusterCallbackAuthAndGuards(t *testing.T) {
	managerMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req api.SwitchRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(api.SwitchStatus{
			TaskID:     req.TaskID,
			ClusterID:  req.ClusterID,
			NodeName:   req.NodeName,
			TargetMode: req.TargetMode,
			Phase:      api.PhasePending,
		})
	}))
	defer managerMock.Close()

	svc := NewService(NewMemoryStore(), NewHTTPDispatcher(managerMock.Client()))
	srv := NewServer(svc, ServerConfig{AuthToken: "admin-token"})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	doReq := func(method, path string, body any, token string) *http.Response {
		t.Helper()
		var reader *bytes.Reader
		if body != nil {
			raw, _ := json.Marshal(body)
			reader = bytes.NewReader(raw)
		} else {
			reader = bytes.NewReader(nil)
		}
		req, err := http.NewRequest(method, ts.URL+path, reader)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do request: %v", err)
		}
		return resp
	}

	// Register two clusters with distinct per-cluster tokens.
	resp := doReq(http.MethodPost, "/api/v1/clusters", api.ClusterRegistration{
		ClusterID:  "c1",
		ManagerURL: managerMock.URL,
		AuthToken:  "c1-secret-token",
	}, "admin-token")
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 on register c1, got %d", resp.StatusCode)
	}
	resp = doReq(http.MethodPost, "/api/v1/clusters", api.ClusterRegistration{
		ClusterID:  "c2",
		ManagerURL: managerMock.URL,
		AuthToken:  "c2-secret-token",
	}, "admin-token")
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 on register c2, got %d", resp.StatusCode)
	}

	// Per-cluster token must NOT work on admin endpoints (no privilege escalation).
	resp = doReq(http.MethodGet, "/api/v1/clusters", nil, "c1-secret-token")
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("cluster token must not authorize admin endpoint, got %d", resp.StatusCode)
	}

	// List clusters must NOT echo auth tokens.
	resp = doReq(http.MethodGet, "/api/v1/clusters", nil, "admin-token")
	var clusters []api.ClusterRegistration
	_ = json.NewDecoder(resp.Body).Decode(&clusters)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(clusters) != 2 {
		t.Fatalf("expected 2 clusters, got code=%d len=%d", resp.StatusCode, len(clusters))
	}
	if clusters[0].AuthToken != "" || clusters[1].AuthToken != "" {
		t.Fatalf("auth token must be redacted from list response")
	}

	// Empty cluster status list encodes as [] (not null).
	resp = doReq(http.MethodGet, "/api/v1/clusters/c2/gpu-mode", nil, "admin-token")
	var rawBuf bytes.Buffer
	_, _ = rawBuf.ReadFrom(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || bytes.TrimSpace(rawBuf.Bytes())[0] != '[' {
		t.Fatalf("expected JSON array [] for empty cluster statuses, got %d %s", resp.StatusCode, rawBuf.String())
	}

	// Body clusterId mismatch must be rejected with 400.
	resp = doReq(http.MethodPost, "/api/v1/clusters/c1/nodes/gpu-node-1/gpu-mode", api.SwitchRequest{
		ClusterID:  "c2",
		TargetMode: api.GPUModeVGPU,
	}, "admin-token")
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 on body clusterId mismatch, got %d", resp.StatusCode)
	}

	// Trigger switch on c1.
	resp = doReq(http.MethodPost, "/api/v1/clusters/c1/nodes/gpu-node-1/gpu-mode", api.SwitchRequest{
		TargetMode: api.GPUModeVGPU,
	}, "admin-token")
	var st api.SwitchStatus
	_ = json.NewDecoder(resp.Body).Decode(&st)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted || st.Phase != api.PhasePending {
		t.Fatalf("expected 202 Pending, got code=%d %+v", resp.StatusCode, st)
	}

	// Cross-cluster callback spoofing (c2 token reporting c1 status) must fail with 401.
	now := time.Now().UTC()
	resp = doReq(http.MethodPost, "/api/v1/callbacks/node-gpu-mode", api.SwitchStatus{
		TaskID:      st.TaskID,
		ClusterID:   "c1",
		NodeName:    "gpu-node-1",
		CurrentMode: api.GPUModeVGPU,
		TargetMode:  api.GPUModeVGPU,
		Phase:       api.PhaseSucceeded,
		Reason:      api.ReasonSwitchSucceeded,
		UpdatedAt:   now,
	}, "c2-secret-token")
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("cross-cluster callback must fail with 401, got %d", resp.StatusCode)
	}

	// Authentic per-cluster callback from c1 succeeds.
	resp = doReq(http.MethodPost, "/api/v1/callbacks/node-gpu-mode", api.SwitchStatus{
		TaskID:      st.TaskID,
		ClusterID:   "c1",
		NodeName:    "gpu-node-1",
		CurrentMode: api.GPUModeVGPU,
		TargetMode:  api.GPUModeVGPU,
		Phase:       api.PhaseSucceeded,
		Reason:      api.ReasonSwitchSucceeded,
		UpdatedAt:   now,
	}, "c1-secret-token")
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on per-cluster callback, got %d", resp.StatusCode)
	}

	// Stale/out-of-order callback for same task must NOT regress Succeeded back to Verifying.
	resp = doReq(http.MethodPost, "/api/v1/callbacks/node-gpu-mode", api.SwitchStatus{
		TaskID:     st.TaskID,
		ClusterID:  "c1",
		NodeName:   "gpu-node-1",
		TargetMode: api.GPUModeVGPU,
		Phase:      api.PhaseVerifying,
		UpdatedAt:  now.Add(-time.Second),
	}, "c1-secret-token")
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on callback ack, got %d", resp.StatusCode)
	}

	// Query status — must remain Succeeded.
	resp = doReq(http.MethodGet, "/api/v1/clusters/c1/nodes/gpu-node-1/gpu-mode", nil, "admin-token")
	var got api.SwitchStatus
	_ = json.NewDecoder(resp.Body).Decode(&got)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || got.Phase != api.PhaseSucceeded {
		t.Fatalf("expected 200 Succeeded (no regression), got code=%d %+v", resp.StatusCode, got)
	}

	// Healthz works without auth; unknown cluster returns 404; invalid callback phase returns 400.
	resp = doReq(http.MethodGet, "/healthz", nil, "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", resp.StatusCode)
	}
	resp = doReq(http.MethodPost, "/api/v1/clusters/unknown/nodes/n1/gpu-mode", api.SwitchRequest{TargetMode: api.GPUModeVGPU}, "admin-token")
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown cluster, got %d", resp.StatusCode)
	}
	resp = doReq(http.MethodPost, "/api/v1/callbacks/node-gpu-mode", api.SwitchStatus{
		ClusterID: "c1",
		NodeName:  "gpu-node-1",
		Phase:     api.SwitchPhase("Bogus"),
	}, "c1-secret-token")
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid callback phase, got %d", resp.StatusCode)
	}

	// Plugin upgrade callback auth & query endpoints.
	resp = doReq(http.MethodPost, "/api/v1/callbacks/plugin-upgrade", api.PluginUpgradeStatus{
		ClusterID:    "c1",
		DesiredImage: "repo/volcano:v1.13.0",
		Strategy:     api.PluginUpgradeStrategyRolling,
		Phase:        api.PluginPhaseUpToDate,
		ReadyNodes:   2,
	}, "c2-secret-token")
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("cross-cluster plugin-upgrade callback must fail with 401, got %d", resp.StatusCode)
	}

	resp = doReq(http.MethodPost, "/api/v1/callbacks/plugin-upgrade", api.PluginUpgradeStatus{
		ClusterID:    "c1",
		DesiredImage: "repo/volcano:v1.13.0",
		Strategy:     api.PluginUpgradeStrategyRolling,
		Phase:        api.PluginPhaseUpToDate,
		ReadyNodes:   2,
	}, "c1-secret-token")
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on authentic plugin-upgrade callback, got %d", resp.StatusCode)
	}

	resp = doReq(http.MethodGet, "/api/v1/clusters/c1/plugin-upgrade", nil, "admin-token")
	var upg api.PluginUpgradeStatus
	_ = json.NewDecoder(resp.Body).Decode(&upg)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || upg.Phase != api.PluginPhaseUpToDate || upg.ReadyNodes != 2 {
		t.Fatalf("unexpected GET plugin-upgrade status: code=%d %+v", resp.StatusCode, upg)
	}

	// Passthrough plugin bootstrap callback auth, monotonic sequence/timestamp ordering, and query endpoints.
	resp = doReq(http.MethodPost, "/api/v1/callbacks/passthrough-plugin", api.PassthroughBootstrapStatus{
		ClusterID:     "c1",
		InstanceID:    "inst-1",
		Sequence:      2,
		DaemonSetName: "nvidia-device-plugin-daemonset",
		ManagedByMaas: true,
		Phase:         api.PassthroughPhaseReady,
		Reason:        api.ReasonPassthroughInstalled,
		ReadyNodes:    2,
		UpdatedAt:     now,
	}, "c2-secret-token")
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("cross-cluster passthrough-plugin callback must fail with 401, got %d", resp.StatusCode)
	}

	resp = doReq(http.MethodPost, "/api/v1/callbacks/passthrough-plugin", api.PassthroughBootstrapStatus{
		ClusterID:     "c1",
		InstanceID:    "inst-1",
		Sequence:      2,
		DaemonSetName: "nvidia-device-plugin-daemonset",
		ManagedByMaas: true,
		Phase:         api.PassthroughPhaseReady,
		Reason:        api.ReasonPassthroughInstalled,
		ReadyNodes:    2,
		UpdatedAt:     now,
	}, "c1-secret-token")
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on authentic passthrough-plugin callback, got %d", resp.StatusCode)
	}

	// Out-of-order lower sequence from same instance (even with newer wall clock) must be ignored.
	resp = doReq(http.MethodPost, "/api/v1/callbacks/passthrough-plugin", api.PassthroughBootstrapStatus{
		ClusterID:     "c1",
		InstanceID:    "inst-1",
		Sequence:      1,
		DaemonSetName: "nvidia-device-plugin-daemonset",
		ManagedByMaas: true,
		Phase:         api.PassthroughPhaseInstalling,
		UpdatedAt:     now.Add(time.Minute),
	}, "c1-secret-token")
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 ack on out-of-order sequence callback, got %d", resp.StatusCode)
	}

	// Missing-timestamp callback from another/legacy sender must NOT overwrite timestamped Ready status.
	resp = doReq(http.MethodPost, "/api/v1/callbacks/passthrough-plugin", api.PassthroughBootstrapStatus{
		ClusterID:     "c1",
		DaemonSetName: "nvidia-device-plugin-daemonset",
		ManagedByMaas: true,
		Phase:         api.PassthroughPhaseInstalling,
	}, "c1-secret-token")
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 ack on missing-timestamp callback, got %d", resp.StatusCode)
	}

	// Equal-timestamp callback must NOT regress settled Ready back to Installing.
	resp = doReq(http.MethodPost, "/api/v1/callbacks/passthrough-plugin", api.PassthroughBootstrapStatus{
		ClusterID:     "c1",
		InstanceID:    "inst-2",
		Sequence:      1,
		DaemonSetName: "nvidia-device-plugin-daemonset",
		ManagedByMaas: true,
		Phase:         api.PassthroughPhaseInstalling,
		UpdatedAt:     now,
	}, "c1-secret-token")
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 ack on equal-timestamp regression callback, got %d", resp.StatusCode)
	}

	resp = doReq(http.MethodGet, "/api/v1/clusters/c1/passthrough-plugin", nil, "admin-token")
	var pt api.PassthroughBootstrapStatus
	_ = json.NewDecoder(resp.Body).Decode(&pt)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || pt.Phase != api.PassthroughPhaseReady || !pt.ManagedByMaas || pt.ReadyNodes != 2 {
		t.Fatalf("unexpected GET passthrough-plugin status: code=%d %+v", resp.StatusCode, pt)
	}
}
