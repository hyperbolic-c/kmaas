package reconciler

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"

	"github.com/sangfor/maas/pkg/api"
	"k8s.io/client-go/util/workqueue"
)

// ErrSwitchInProgress is returned when a switch is already running for the target node.
var ErrSwitchInProgress = errors.New("switch already in progress for node")

const (
	defaultMaxRetries      = 5
	defaultNotifyQueueSize = 128
)

// StatusCallback is invoked asynchronously whenever a node's switch status changes.
type StatusCallback func(ctx context.Context, status api.SwitchStatus)

// Worker runs an asynchronous client-go rate-limiting workqueue on top of Reconciler.
type Worker struct {
	reconciler *Reconciler
	queue      workqueue.TypedRateLimitingInterface[string]
	onStatus   StatusCallback
	maxRetries int

	notifyCh   chan api.SwitchStatus
	notifyDone chan struct{}
	runDone    chan struct{}

	mu       sync.RWMutex
	requests map[string]api.SwitchRequest
	statuses map[string]api.SwitchStatus
}

// NewWorker creates a Worker backed by a client-go TypedRateLimitingQueue.
func NewWorker(reconciler *Reconciler, onStatus StatusCallback) *Worker {
	return &Worker{
		reconciler: reconciler,
		queue: workqueue.NewTypedRateLimitingQueue(
			workqueue.DefaultTypedControllerRateLimiter[string](),
		),
		onStatus:   onStatus,
		maxRetries: defaultMaxRetries,
		notifyCh:   make(chan api.SwitchStatus, defaultNotifyQueueSize),
		notifyDone: make(chan struct{}),
		runDone:    make(chan struct{}),
		requests:   make(map[string]api.SwitchRequest),
		statuses:   make(map[string]api.SwitchStatus),
	}
}

// SetMaxRetries overrides the transient error retry budget before marking a task Failed.
func (w *Worker) SetMaxRetries(n int) {
	if n > 0 {
		w.maxRetries = n
	}
}

// Enqueue records the desired switch request for req.NodeName and schedules reconciliation.
// It returns ErrSwitchInProgress if a non-terminal switch is already active on req.NodeName.
func (w *Worker) Enqueue(req api.SwitchRequest) (api.SwitchStatus, error) {
	w.mu.Lock()
	if prev, ok := w.statuses[req.NodeName]; ok && !prev.Phase.IsTerminal() {
		w.mu.Unlock()
		return prev, fmt.Errorf("%w: %s (task=%s, phase=%s)", ErrSwitchInProgress, req.NodeName, prev.TaskID, prev.Phase)
	}

	initial := api.SwitchStatus{
		TaskID:     req.TaskID,
		ClusterID:  req.ClusterID,
		NodeName:   req.NodeName,
		TargetMode: req.TargetMode,
		Phase:      api.PhasePending,
		Message:    "switch request queued for reconciliation",
		UpdatedAt:  time.Now().UTC(),
	}

	w.requests[req.NodeName] = req
	w.statuses[req.NodeName] = initial
	w.mu.Unlock()

	w.queue.Add(req.NodeName)
	return initial, nil
}

// GetStatus returns the latest recorded SwitchStatus for nodeName.
func (w *Worker) GetStatus(nodeName string) (api.SwitchStatus, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	st, ok := w.statuses[nodeName]
	return st, ok
}

// ListStatuses returns all recorded node statuses sorted by NodeName.
func (w *Worker) ListStatuses() []api.SwitchStatus {
	w.mu.RLock()
	defer w.mu.RUnlock()
	out := make([]api.SwitchStatus, 0, len(w.statuses))
	for _, st := range w.statuses {
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].NodeName < out[j].NodeName
	})
	return out
}

// Run starts processing queued node keys until ctx is cancelled, then drains pending callbacks.
func (w *Worker) Run(ctx context.Context) {
	defer close(w.runDone)

	// Run callback delivery on a separate goroutine so slow/unreachable controller
	// callbacks never block node reconciliation.
	go func() {
		defer close(w.notifyDone)
		for st := range w.notifyCh {
			if w.onStatus == nil {
				continue
			}
			cbCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			w.onStatus(cbCtx, st)
			cancel()
		}
	}()

	go func() {
		<-ctx.Done()
		w.queue.ShutDown()
	}()

	for w.processNextItem(ctx) {
	}

	close(w.notifyCh)
	<-w.notifyDone
}

// Wait blocks until Run has finished draining the queue and all callbacks.
func (w *Worker) Wait() {
	<-w.runDone
}

func (w *Worker) processNextItem(ctx context.Context) bool {
	nodeName, shutdown := w.queue.Get()
	if shutdown {
		return false
	}
	defer w.queue.Done(nodeName)

	w.mu.RLock()
	req, ok := w.requests[nodeName]
	w.mu.RUnlock()
	if !ok {
		w.queue.Forget(nodeName)
		return true
	}

	res, err := w.reconciler.Reconcile(ctx, req)
	if err != nil {
		retries := w.queue.NumRequeues(nodeName)
		if retries < w.maxRetries {
			log.Printf("[maas-manager] transient reconcile error for node %q (attempt %d/%d): %v",
				nodeName, retries+1, w.maxRetries, err)
			w.queue.AddRateLimited(nodeName)
			return true
		}

		log.Printf("[maas-manager] reconcile retries exhausted for node %q: %v", nodeName, err)
		failed := res.Status
		if failed.NodeName == "" {
			failed = api.SwitchStatus{
				TaskID:     req.TaskID,
				ClusterID:  req.ClusterID,
				NodeName:   req.NodeName,
				TargetMode: req.TargetMode,
				UpdatedAt:  time.Now().UTC(),
			}
		}
		failed.Phase = api.PhaseFailed
		failed.Reason = api.ReasonReconcileError
		failed.Message = err.Error()
		w.recordAndNotify(failed)
		w.queue.Forget(nodeName)
		return true
	}

	if res.Status.NodeName != "" {
		w.recordAndNotify(res.Status)
	}

	if res.RequeueAfter > 0 {
		w.queue.Forget(nodeName)
		w.queue.AddAfter(nodeName, res.RequeueAfter)
		return true
	}

	w.queue.Forget(nodeName)
	return true
}

func (w *Worker) recordAndNotify(st api.SwitchStatus) {
	w.mu.Lock()
	prev, hadPrev := w.statuses[st.NodeName]
	w.statuses[st.NodeName] = st
	w.mu.Unlock()

	if w.onStatus == nil {
		return
	}
	if !hadPrev || prev.Phase != st.Phase || prev.Reason != st.Reason || st.Phase.IsTerminal() {
		select {
		case w.notifyCh <- st:
		default:
			log.Printf("[maas-manager] status callback queue full; dropping intermediate update for %q (%s)", st.NodeName, st.Phase)
		}
	}
}
