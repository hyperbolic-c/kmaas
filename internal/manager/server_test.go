package manager

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sangfor/maas/internal/manager/bootstrap"
	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/reconciler"
	"github.com/sangfor/maas/pkg/api"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestManagerServerEndpointsAndAuth(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "gpu-node-1",
			Labels: map[string]string{checker.LabelNvidiaGPUPresent: "true"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{checker.ResourceNvidiaGPU: resource.MustParse("1")},
		},
	}
	client := fake.NewSimpleClientset(node)
	rec := reconciler.New(client, reconciler.Config{RequeueInterval: 20 * time.Millisecond})
	worker := reconciler.NewWorker(rec, nil)
	go worker.Run(ctx)

	srv := NewServer(worker, ServerConfig{
		ClusterID: "cluster-gpu-1",
		AuthToken: "secret-mgr-token",
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Healthz should work without auth.
	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", resp.StatusCode)
	}

	// 2. Unauthorized request should fail with 401.
	reqBody, _ := json.Marshal(api.SwitchRequest{TargetMode: api.GPUModeVGPU})
	resp, err = http.Post(ts.URL+"/api/v1/nodes/gpu-node-1/gpu-mode", "application/json", bytes.NewReader(reqBody))
	if err != nil {
		t.Fatalf("unauthorized POST failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", resp.StatusCode)
	}

	// 3. Invalid request (switch back to passthrough) should fail with 400.
	badBody, _ := json.Marshal(api.SwitchRequest{TargetMode: api.GPUModePassthrough})
	httpReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/nodes/gpu-node-1/gpu-mode", bytes.NewReader(badBody))
	httpReq.Header.Set("Authorization", "Bearer secret-mgr-token")
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("POST bad mode failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for passthrough targetMode, got %d", resp.StatusCode)
	}

	// 3b. Unknown JSON field must be rejected with 400 (strict decoding).
	typoReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/nodes/gpu-node-1/gpu-mode",
		bytes.NewBufferString(`{"targetMode":"vgpu","cordonDuringSwtich":false}`))
	typoReq.Header.Set("Authorization", "Bearer secret-mgr-token")
	typoReq.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(typoReq)
	if err != nil {
		t.Fatalf("POST unknown field failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown JSON field, got %d", resp.StatusCode)
	}

	// 4. Valid authorized request should return 202 Accepted and be queryable.
	validBody, _ := json.Marshal(api.SwitchRequest{
		TaskID:     "task-mgr-1",
		TargetMode: api.GPUModeVGPU,
	})
	httpReq, _ = http.NewRequest(http.MethodPost, ts.URL+"/api/v1/nodes/gpu-node-1/gpu-mode", bytes.NewReader(validBody))
	httpReq.Header.Set("Authorization", "Bearer secret-mgr-token")
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("POST valid mode failed: %v", err)
	}
	var accepted api.SwitchStatus
	if err := json.NewDecoder(resp.Body).Decode(&accepted); err != nil {
		t.Fatalf("decode response failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d", resp.StatusCode)
	}
	if accepted.NodeName != "gpu-node-1" || accepted.ClusterID != "cluster-gpu-1" || accepted.Phase != api.PhasePending {
		t.Fatalf("unexpected accepted status: %+v", accepted)
	}

	// 5. GET status endpoint returns current status.
	getReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v1/nodes/gpu-node-1/gpu-mode", nil)
	getReq.Header.Set("Authorization", "Bearer secret-mgr-token")
	resp, err = http.DefaultClient.Do(getReq)
	if err != nil {
		t.Fatalf("GET status failed: %v", err)
	}
	var status api.SwitchStatus
	if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
		t.Fatalf("decode status failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || status.NodeName != "gpu-node-1" {
		t.Fatalf("unexpected GET status: code=%d body=%+v", resp.StatusCode, status)
	}
}

func TestManagerServerPassthroughPluginEndpoint(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "daemonsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca := action.(k8stesting.CreateAction)
		ds := ca.GetObject().(*appsv1.DaemonSet).DeepCopy()
		ds.Generation = 1
		ds.Status.ObservedGeneration = 1
		ds.Status.DesiredNumberScheduled = 1
		ds.Status.UpdatedNumberScheduled = 1
		ds.Status.NumberReady = 1
		ds.Status.NumberAvailable = 1
		if err := client.Tracker().Add(ds); err != nil {
			return true, nil, err
		}
		return true, ds, nil
	})
	b := bootstrap.New(client, bootstrap.Config{
		ClusterID: "cluster-gpu-1",
		Enabled:   true,
	})
	runner := bootstrap.NewRunner(b, nil)
	go runner.Run(ctx)
	defer func() {
		cancel()
		runner.Wait()
	}()

	srv := NewServer(nil, ServerConfig{
		ClusterID:            "cluster-gpu-1",
		AuthToken:            "secret-mgr-token",
		PassthroughBootstrap: runner,
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Wait until bootstrap records status.
	deadline := time.Now().Add(3 * time.Second)
	var got api.PassthroughBootstrapStatus
	for time.Now().Before(deadline) {
		req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v1/passthrough-plugin", nil)
		req.Header.Set("Authorization", "Bearer secret-mgr-token")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET /api/v1/passthrough-plugin failed: %v", err)
		}
		if resp.StatusCode == http.StatusOK {
			_ = json.NewDecoder(resp.Body).Decode(&got)
			resp.Body.Close()
			if got.Phase == api.PassthroughPhaseReady {
				break
			}
		} else {
			resp.Body.Close()
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got.Phase != api.PassthroughPhaseReady || !got.ManagedByMaas {
		t.Fatalf("expected Ready managed by maas, got %+v", got)
	}
}
