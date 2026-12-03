package reporter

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

func TestHTTPReporterSuccessAndRetry(t *testing.T) {
	var attempts atomic.Int32
	var received api.NodeHardwareReport
	var gotAuth string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/nodes/c86-node-1/hardware-report" {
			http.Error(w, "bad route", http.StatusNotFound)
			return
		}
		gotAuth = r.Header.Get("Authorization")
		if attempts.Add(1) == 1 {
			http.Error(w, "temporary failure", http.StatusBadGateway)
			return
		}
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	rep := NewHTTPReporter(srv.URL, "agent-secret", srv.Client())
	rep.RetryBackoff = 5 * time.Millisecond

	err := rep.Report(context.Background(), api.NodeHardwareReport{
		ClusterID: "cluster-1",
		NodeName:  "c86-node-1",
		Arch:      api.CPUArchC86,
		Devices:   []api.AcceleratorDevice{{Vendor: api.VendorHygon, Count: 4}},
	})
	if err != nil {
		t.Fatalf("Report failed: %v", err)
	}
	if attempts.Load() != 2 || gotAuth != "Bearer agent-secret" || received.Arch != api.CPUArchC86 {
		t.Fatalf("unexpected delivery: attempts=%d auth=%q report=%+v", attempts.Load(), gotAuth, received)
	}
}
