package bootstrap

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestRunnerRetriesTransientErrorCallbackDeliveryAndConvergesToReady(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	client := fake.NewSimpleClientset()
	var getAttempts atomic.Int32
	client.PrependReactor("get", "daemonsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if getAttempts.Add(1) == 1 {
			return true, nil, errors.New("transient apiserver hiccup")
		}
		return false, nil, nil
	})
	client.PrependReactor("create", "daemonsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca := action.(k8stesting.CreateAction)
		ds := ca.GetObject().(*appsv1.DaemonSet).DeepCopy()
		ds.UID = types.UID("ds-uid-runner")
		ds.Generation = 1
		ds.Status.DesiredNumberScheduled = 1
		ds.Status.NumberReady = 0
		if err := client.Tracker().Add(ds); err != nil {
			return true, nil, err
		}
		return true, ds, nil
	})

	var mu sync.Mutex
	var delivered []api.PassthroughBootstrapStatus
	var failCallbacks atomic.Bool
	failCallbacks.Store(true) // Simulate controller 401 before cluster registration.

	b := New(client, Config{
		ClusterID:       "gpu-cluster-1",
		Enabled:         true,
		RequeueInterval: 20 * time.Millisecond,
	})
	runner := NewRunner(b, func(_ context.Context, st api.PassthroughBootstrapStatus) error {
		if failCallbacks.Load() {
			return errors.New("controller callback returned HTTP 401: unauthorized")
		}
		mu.Lock()
		delivered = append(delivered, st)
		mu.Unlock()
		return nil
	})
	runner.CallbackRetryBase = 15 * time.Millisecond
	runner.CallbackRetryMax = 30 * time.Millisecond

	go runner.Run(ctx)
	defer func() {
		cancel()
		runner.Wait()
	}()

	// Wait for Installing after transient API error retry.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if st, ok := runner.GetStatus(); ok && st.Phase == api.PassthroughPhaseInstalling {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	st, ok := runner.GetStatus()
	if !ok || st.Phase != api.PassthroughPhaseInstalling {
		t.Fatalf("expected Installing after retry, got ok=%v st=%+v", ok, st)
	}

	// Mark DS Ready while callbacks are STILL failing (simulates manager reaching Ready before registration).
	ds, err := client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.PassthroughDaemonSetName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get created DS: %v", err)
	}
	ds.Status.ObservedGeneration = 1
	ds.Status.DesiredNumberScheduled = 1
	ds.Status.UpdatedNumberScheduled = 1
	ds.Status.NumberReady = 1
	ds.Status.NumberAvailable = 1
	if _, err := client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).UpdateStatus(ctx, ds, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update DS status: %v", err)
	}

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if st, ok := runner.GetStatus(); ok && st.Phase == api.PassthroughPhaseReady {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Now allow callbacks (cluster registered): Runner must retry and deliver the final Ready snapshot!
	failCallbacks.Store(false)
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(delivered)
		var last api.PassthroughBootstrapStatus
		if n > 0 {
			last = delivered[n-1]
		}
		mu.Unlock()
		if n > 0 && last.Phase == api.PassthroughPhaseReady {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	mu.Lock()
	if len(delivered) == 0 || delivered[len(delivered)-1].Phase != api.PassthroughPhaseReady {
		t.Fatalf("expected final Ready snapshot delivered after recovery, got %+v", delivered)
	}
	last := delivered[len(delivered)-1]
	if last.InstanceID == "" || last.Sequence == 0 {
		t.Fatalf("expected non-empty InstanceID and monotonic Sequence, got %+v", last)
	}
	mu.Unlock()

	// Delete the DS after bootstrap has settled; runner must NOT recreate it.
	if err := client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Delete(ctx, manifests.PassthroughDaemonSetName, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete DS: %v", err)
	}
	time.Sleep(80 * time.Millisecond)
	if _, err := client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.PassthroughDaemonSetName, metav1.GetOptions{}); err == nil {
		t.Fatalf("settled bootstrap runner must not recreate deleted passthrough DS")
	}
}

func TestRunnerBoundedShutdownAndMessageDedup(t *testing.T) {
	// Verify statusChanged detects Message and ManagedByMaas changes (Low 1).
	base := api.PassthroughBootstrapStatus{
		Phase:         api.PassthroughPhaseFailed,
		Reason:        api.ReasonBootstrapError,
		ManagedByMaas: false,
		Message:       "error A",
	}
	diffMsg := base
	diffMsg.Message = "error B"
	if !statusChanged(base, diffMsg) {
		t.Fatalf("expected statusChanged=true when Message changes")
	}
	diffManaged := base
	diffManaged.ManagedByMaas = true
	if !statusChanged(base, diffManaged) {
		t.Fatalf("expected statusChanged=true when ManagedByMaas changes")
	}

	// Verify shutdown flush is bounded by ShutdownFlushTimeout even if callback hangs.
	ctx, cancel := context.WithCancel(context.Background())
	client := fake.NewSimpleClientset()
	attachReadyOnCreateReactor(client, 1)

	b := New(client, Config{ClusterID: "c1", Enabled: true})
	runner := NewRunner(b, func(cbCtx context.Context, _ api.PassthroughBootstrapStatus) error {
		<-cbCtx.Done()
		return cbCtx.Err()
	})
	runner.ShutdownFlushTimeout = 80 * time.Millisecond

	go runner.Run(ctx)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := runner.GetStatus(); ok {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	start := time.Now()
	cancel()
	runner.Wait()
	if elapsed := time.Since(start); elapsed > 600*time.Millisecond {
		t.Fatalf("expected bounded shutdown within ShutdownFlushTimeout, took %v", elapsed)
	}
}
