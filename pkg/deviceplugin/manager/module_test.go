package manager_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/deviceplugin"
	"github.com/sangfor/maas/pkg/deviceplugin/adapter/memstore"
	dpmanager "github.com/sangfor/maas/pkg/deviceplugin/manager"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

type flakySink struct {
	inner     dpmanager.ObservedStateSink
	failTimes atomic.Int32
	attempts  atomic.Int32
}

func (f *flakySink) ReportPassthroughBootstrap(ctx context.Context, st api.PassthroughBootstrapStatus) error {
	return f.inner.ReportPassthroughBootstrap(ctx, st)
}

func (f *flakySink) ReportPluginUpgrade(ctx context.Context, st api.PluginUpgradeStatus) error {
	return f.inner.ReportPluginUpgrade(ctx, st)
}

func (f *flakySink) ReportNodeSwitchStatus(ctx context.Context, st api.SwitchStatus) error {
	f.attempts.Add(1)
	if f.failTimes.Add(-1) >= 0 {
		return errors.New("simulated PG write failure")
	}
	return f.inner.ReportNodeSwitchStatus(ctx, st)
}

func (f *flakySink) ReportNodeDeviceStack(ctx context.Context, st api.NodeDeviceStackStatus) error {
	return f.inner.ReportNodeDeviceStack(ctx, st)
}

type staticHydrator struct {
	mu       sync.Mutex
	statuses []api.SwitchStatus
}

func (h *staticHydrator) LoadNodeSwitchStatuses(_ context.Context, _ string) ([]api.SwitchStatus, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]api.SwitchStatus(nil), h.statuses...), nil
}

func TestManagerResumesInterruptedHydratedTaskAndRetriesReporter(t *testing.T) {
	const clusterID = "resume-cluster"

	store := memstore.New()
	_, err := store.UpsertNodeSwitchTask(context.Background(), clusterID, api.SwitchRequest{
		TaskID:     "task-interrupted-1",
		ClusterID:  clusterID,
		NodeName:   "cpu-node",
		TargetMode: api.GPUModeVGPU,
	})
	if err != nil {
		t.Fatalf("UpsertNodeSwitchTask: %v", err)
	}

	// Simulate an interrupted non-terminal task from a crashed prior manager instance.
	hydrator := &staticHydrator{
		statuses: []api.SwitchStatus{
			{
				TaskID:     "task-interrupted-1",
				ClusterID:  clusterID,
				NodeName:   "cpu-node",
				TargetMode: api.GPUModeVGPU,
				Phase:      api.PhaseChecking,
				UpdatedAt:  time.Now().UTC().Add(-time.Minute),
			},
		},
	}

	sink := &flakySink{inner: store}
	sink.failTimes.Store(2) // fail first 2 PG writes to verify coalescingReporter retry

	kubeClient := fake.NewSimpleClientset(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-node"},
	})

	mod, err := dpmanager.NewModule(dpmanager.Options{
		ClusterID:       clusterID,
		KubeClient:      kubeClient,
		DesiredSource:   store,
		ObservedSink:    sink,
		StateHydrator:   hydrator,
		SyncInterval:    25 * time.Millisecond,
		ReportRetryBase: 15 * time.Millisecond,
		ReportRetryMax:  50 * time.Millisecond,
		Features:        dpmanager.FeatureToggles{GPUModeSwitch: true},
		Logger:          deviceplugin.NopLogger{},
	})
	if err != nil {
		t.Fatalf("NewModule: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = mod.Start(ctx) }()

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		st, _ := store.GetNodeSwitchStatus(ctx, clusterID, "cpu-node")
		if st != nil && st.TaskID == "task-interrupted-1" && st.Phase == api.PhaseTerminated && st.Reason == api.ReasonNonNvidiaGPU {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	mod.Wait()

	st, _ := store.GetNodeSwitchStatus(context.Background(), clusterID, "cpu-node")
	if st == nil || st.Phase != api.PhaseTerminated || st.Reason != api.ReasonNonNvidiaGPU {
		t.Fatalf("expected interrupted hydrated task to resume and report Terminated(NonNvidiaGPU) after reporter retries, got %+v (attempts=%d)", st, sink.attempts.Load())
	}
	if sink.attempts.Load() < 3 {
		t.Fatalf("expected at least 3 sink delivery attempts (2 failures + 1 success), got %d", sink.attempts.Load())
	}
}
