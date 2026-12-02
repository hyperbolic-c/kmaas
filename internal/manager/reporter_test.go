package manager

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sangfor/maas/pkg/api"
)

func TestHTTPStatusReporterSuccessAndRetry(t *testing.T) {
	var attempts atomic.Int32
	var received api.SwitchStatus
	var gotAuth string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/callbacks/node-gpu-mode" || r.Method != http.MethodPost {
			http.Error(w, "bad route", http.StatusNotFound)
			return
		}
		gotAuth = r.Header.Get("Authorization")
		n := attempts.Add(1)
		if n == 1 {
			http.Error(w, "temporary error", http.StatusServiceUnavailable)
			return
		}
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	reporter := NewHTTPStatusReporter(srv.URL, "token-123", srv.Client())
	reporter.MaxRetries = 3
	reporter.RetryBackoff = 5 * time.Millisecond

	st := api.SwitchStatus{
		TaskID:     "task-1",
		ClusterID:  "cluster-1",
		NodeName:   "gpu-node-1",
		TargetMode: api.GPUModeVGPU,
		Phase:      api.PhaseSucceeded,
		Reason:     api.ReasonSwitchSucceeded,
	}

	if err := reporter.Report(context.Background(), st); err != nil {
		t.Fatalf("Report() unexpected error: %v", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected 2 attempts (1 retry), got %d", attempts.Load())
	}
	if gotAuth != "Bearer token-123" {
		t.Fatalf("expected Bearer token-123, got %q", gotAuth)
	}
	if received.TaskID != "task-1" || received.Phase != api.PhaseSucceeded {
		t.Fatalf("unexpected received payload: %+v", received)
	}
}

func TestHTTPStatusReporterPluginUpgradeCallback(t *testing.T) {
	var gotPath string
	var received api.PluginUpgradeStatus
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&received)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	reporter := NewHTTPStatusReporter(srv.URL, "tok", srv.Client())
	err := reporter.ReportPluginUpgrade(context.Background(), api.PluginUpgradeStatus{
		ClusterID:    "c1",
		DesiredImage: "repo/volcano:v1.13.0",
		Phase:        api.PluginPhaseUpToDate,
	})
	if err != nil {
		t.Fatalf("ReportPluginUpgrade failed: %v", err)
	}
	if gotPath != "/api/v1/callbacks/plugin-upgrade" || received.Phase != api.PluginPhaseUpToDate {
		t.Fatalf("unexpected callback path=%q payload=%+v", gotPath, received)
	}
}

func TestHTTPStatusReporterPassthroughBootstrapCallback(t *testing.T) {
	var gotPath string
	var received api.PassthroughBootstrapStatus
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&received)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	reporter := NewHTTPStatusReporter(srv.URL, "tok", srv.Client())
	err := reporter.ReportPassthroughBootstrap(context.Background(), api.PassthroughBootstrapStatus{
		ClusterID:     "c1",
		DaemonSetName: "nvidia-device-plugin-daemonset",
		ManagedByMaas: true,
		Phase:         api.PassthroughPhaseReady,
		Reason:        api.ReasonPassthroughInstalled,
	})
	if err != nil {
		t.Fatalf("ReportPassthroughBootstrap failed: %v", err)
	}
	if gotPath != "/api/v1/callbacks/passthrough-plugin" || received.Phase != api.PassthroughPhaseReady || !received.ManagedByMaas {
		t.Fatalf("unexpected callback path=%q payload=%+v", gotPath, received)
	}
}
