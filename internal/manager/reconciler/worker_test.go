package reconciler

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/pkg/api"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestWorkerProcessesQueueAndReportsStatus(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	node := newNvidiaPassthroughNode("gpu-node-1")
	node.Status.Allocatable[checker.ResourceVolcanoVGPUNum] = resource.MustParse("10")
	client := fake.NewSimpleClientset(node, newReadyVolcanoPod("gpu-node-1"))

	rec := New(client, Config{RequeueInterval: 20 * time.Millisecond})

	var mu sync.Mutex
	var reported []api.SwitchPhase
	doneCh := make(chan api.SwitchStatus, 1)

	worker := NewWorker(rec, func(_ context.Context, st api.SwitchStatus) {
		mu.Lock()
		reported = append(reported, st.Phase)
		mu.Unlock()
		if st.Phase.IsTerminal() {
			select {
			case doneCh <- st:
			default:
			}
		}
	})

	go worker.Run(ctx)

	initial, err := worker.Enqueue(api.SwitchRequest{
		TaskID:     "task-w1",
		ClusterID:  "cluster-1",
		NodeName:   "gpu-node-1",
		TargetMode: api.GPUModeVGPU,
	})
	if err != nil {
		t.Fatalf("Enqueue unexpected error: %v", err)
	}
	if initial.Phase != api.PhasePending {
		t.Fatalf("expected initial phase Pending, got %s", initial.Phase)
	}

	select {
	case final := <-doneCh:
		if final.Phase != api.PhaseSucceeded {
			t.Fatalf("expected final phase Succeeded, got %+v", final)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for worker reconciliation")
	}

	got, ok := worker.GetStatus("gpu-node-1")
	if !ok || got.Phase != api.PhaseSucceeded {
		t.Fatalf("GetStatus mismatch: ok=%v status=%+v", ok, got)
	}
	if len(worker.ListStatuses()) != 1 {
		t.Fatalf("expected 1 status in ListStatuses")
	}

	updated, err := client.CoreV1().Nodes().Get(ctx, "gpu-node-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get node failed: %v", err)
	}
	if updated.Labels[api.NodeGPUModeLabel] != string(api.GPUModeVGPU) {
		t.Fatalf("expected node label vgpu, got %v", updated.Labels)
	}

	cancel()
	worker.Wait()
}

func TestWorkerRejectsConcurrentEnqueueAndHandlesTransientRetries(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	node := newNvidiaPassthroughNode("gpu-node-1")
	oldPod := newPassthroughPod("gpu-node-1")
	client := fake.NewSimpleClientset(node, newPassthroughDaemonSet(), oldPod)

	var transientFailures atomic.Int32
	client.PrependReactor("get", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if transientFailures.Add(1) == 1 {
			return true, nil, errors.New("apiserver temporary hiccup")
		}
		return false, nil, nil
	})

	rec := New(client, Config{RequeueInterval: 50 * time.Millisecond})

	var mu sync.Mutex
	var phases []api.SwitchPhase
	uninstallingCh := make(chan struct{}, 1)

	worker := NewWorker(rec, func(_ context.Context, st api.SwitchStatus) {
		mu.Lock()
		phases = append(phases, st.Phase)
		mu.Unlock()
		if st.Phase == api.PhaseUninstallingOldPlugin {
			select {
			case uninstallingCh <- struct{}{}:
			default:
			}
		}
	})
	worker.SetMaxRetries(3)

	go worker.Run(ctx)

	if _, err := worker.Enqueue(api.SwitchRequest{
		TaskID:     "task-1",
		NodeName:   "gpu-node-1",
		TargetMode: api.GPUModeVGPU,
	}); err != nil {
		t.Fatalf("first Enqueue failed: %v", err)
	}

	// Second Enqueue while task-1 is non-terminal must fail with ErrSwitchInProgress.
	if _, err := worker.Enqueue(api.SwitchRequest{
		TaskID:     "task-2",
		NodeName:   "gpu-node-1",
		TargetMode: api.GPUModeVGPU,
	}); !errors.Is(err, ErrSwitchInProgress) {
		t.Fatalf("expected ErrSwitchInProgress on duplicate enqueue, got %v", err)
	}

	select {
	case <-uninstallingCh:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for retry recovery to PhaseUninstallingOldPlugin")
	}

	// Ensure the transient error did NOT emit a premature terminal PhaseFailed.
	mu.Lock()
	for _, p := range phases {
		if p == api.PhaseFailed {
			mu.Unlock()
			t.Fatalf("transient error must not emit premature PhaseFailed: phases=%v", phases)
		}
	}
	mu.Unlock()

	cancel()
	worker.Wait()
}
