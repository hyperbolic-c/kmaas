package bootstrap

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sync"
	"time"

	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/deviceplugin"
	"k8s.io/client-go/util/workqueue"
)

const (
	bootstrapQueueKey           = "default-passthrough-plugin"
	defaultCallbackRetryBase    = 500 * time.Millisecond
	defaultCallbackRetryMax     = 10 * time.Second
	defaultCallbackAttemptLimit = 10 * time.Second
	defaultShutdownFlushTimeout = 5 * time.Second
)

// StatusCallback delivers the latest passthrough bootstrap status to maas-controller.
// Returning a non-nil error causes Runner to retry delivery with bounded exponential backoff.
type StatusCallback func(ctx context.Context, status api.PassthroughBootstrapStatus) error

// Runner drives Bootstrapper on manager startup with rate-limited retries until
// the default passthrough plugin reaches a settled state or ctx is cancelled.
// Status callbacks coalesce intermediate snapshots, retry until delivered, and
// respect a single bounded shutdown flush deadline.
type Runner struct {
	bootstrapper *Bootstrapper
	onStatus     StatusCallback
	logger       deviceplugin.Logger
	instanceID   string

	CallbackRetryBase    time.Duration
	CallbackRetryMax     time.Duration
	ShutdownFlushTimeout time.Duration

	queue      workqueue.TypedRateLimitingInterface[string]
	notifySig  chan struct{}
	notifyDone chan struct{}
	runDone    chan struct{}

	mu              sync.RWMutex
	status          api.PassthroughBootstrapStatus
	hasStatus       bool
	sequence        uint64
	deliveredSeq    uint64
	hasPendingFlush bool
}

// NewRunner creates a startup bootstrap Runner.
func NewRunner(bootstrapper *Bootstrapper, onStatus StatusCallback) *Runner {
	return &Runner{
		bootstrapper:         bootstrapper,
		onStatus:             onStatus,
		logger:               deviceplugin.NewStdLogger("[maas-manager]"),
		instanceID:           newInstanceID(),
		CallbackRetryBase:    defaultCallbackRetryBase,
		CallbackRetryMax:     defaultCallbackRetryMax,
		ShutdownFlushTimeout: defaultShutdownFlushTimeout,
		queue: workqueue.NewTypedRateLimitingQueue(
			workqueue.DefaultTypedControllerRateLimiter[string](),
		),
		notifySig:  make(chan struct{}, 1),
		notifyDone: make(chan struct{}),
		runDone:    make(chan struct{}),
	}
}

// SetLogger configures a custom logger for bootstrap runner output.
func (r *Runner) SetLogger(l deviceplugin.Logger) {
	if l != nil {
		r.logger = l
	}
}

// ApplySpec updates passthrough bootstrap settings dynamically (e.g., from PG pull-sync)
// and triggers an immediate reconciliation pass.
func (r *Runner) ApplySpec(spec api.PassthroughBootstrapSpec) error {
	if err := spec.Validate(); err != nil {
		return err
	}
	r.bootstrapper.ApplySpec(spec)
	r.queue.Add(bootstrapQueueKey)
	return nil
}

// GetStatus returns the latest recorded PassthroughBootstrapStatus.
func (r *Runner) GetStatus() (api.PassthroughBootstrapStatus, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.status, r.hasStatus
}

// Run executes the startup bootstrap loop until ctx cancels.
func (r *Runner) Run(ctx context.Context) {
	defer close(r.runDone)

	go r.runNotifier(ctx)

	r.queue.Add(bootstrapQueueKey)

	go func() {
		<-ctx.Done()
		r.queue.ShutDown()
	}()

	for r.processNextItem(ctx) {
	}

	<-r.notifyDone
}

// Wait blocks until Run has finished draining the queue and bounded shutdown flush.
func (r *Runner) Wait() {
	<-r.runDone
}

func (r *Runner) processNextItem(ctx context.Context) bool {
	key, shutdown := r.queue.Get()
	if shutdown {
		return false
	}
	defer r.queue.Done(key)

	res, err := r.bootstrapper.Reconcile(ctx)
	if res.Status.Phase != "" {
		r.recordAndNotify(res.Status)
	}
	if err != nil {
		r.logger.Warnf("passthrough bootstrap error: %v", err)
		r.queue.AddRateLimited(key)
		return true
	}

	if !res.Status.Phase.IsSettled() && res.RequeueAfter > 0 {
		r.queue.Forget(key)
		r.queue.AddAfter(key, res.RequeueAfter)
		return true
	}

	r.queue.Forget(key)
	return true
}

func (r *Runner) recordAndNotify(st api.PassthroughBootstrapStatus) {
	r.mu.Lock()
	prev := r.status
	hadPrev := r.hasStatus
	changed := !hadPrev || statusChanged(prev, st)
	if changed {
		r.sequence++
		st.InstanceID = r.instanceID
		st.Sequence = r.sequence
		r.status = st
		r.hasStatus = true
		r.hasPendingFlush = true
	}
	r.mu.Unlock()

	if changed && r.onStatus != nil {
		select {
		case r.notifySig <- struct{}{}:
		default:
		}
	}
}

func (r *Runner) runNotifier(ctx context.Context) {
	defer close(r.notifyDone)
	if r.onStatus == nil {
		<-ctx.Done()
		return
	}

	retryBase := r.CallbackRetryBase
	if retryBase <= 0 {
		retryBase = defaultCallbackRetryBase
	}
	retryMax := r.CallbackRetryMax
	if retryMax <= 0 {
		retryMax = defaultCallbackRetryMax
	}
	shutdownTimeout := r.ShutdownFlushTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = defaultShutdownFlushTimeout
	}

	backoff := retryBase
	var retryTimer *time.Timer
	var retryCh <-chan time.Time

	stopTimer := func() {
		if retryTimer != nil {
			if !retryTimer.Stop() {
				select {
				case <-retryTimer.C:
				default:
				}
			}
			retryTimer = nil
			retryCh = nil
		}
	}
	defer stopTimer()

	deliverLatest := func(parentCtx context.Context, attemptTimeout time.Duration) bool {
		snap, ok := r.pendingSnapshot()
		if !ok {
			return true
		}
		cbCtx, cancel := context.WithTimeout(parentCtx, attemptTimeout)
		err := r.onStatus(cbCtx, snap)
		cancel()
		if err != nil {
			r.logger.Warnf("passthrough bootstrap callback failed (seq=%d phase=%s): %v", snap.Sequence, snap.Phase, err)
			return false
		}
		r.markDelivered(snap.Sequence)
		return true
	}

	for {
		select {
		case <-ctx.Done():
			stopTimer()
			// Perform at most one final delivery attempt for the latest undelivered snapshot
			// within a single bounded shutdown timeout.
			if _, ok := r.pendingSnapshot(); ok {
				flushCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
				_ = deliverLatest(flushCtx, shutdownTimeout)
				cancel()
			}
			return

		case <-r.notifySig:
			stopTimer()
			backoff = retryBase
			if !deliverLatest(ctx, defaultCallbackAttemptLimit) && ctx.Err() == nil {
				retryTimer = time.NewTimer(backoff)
				retryCh = retryTimer.C
			}

		case <-retryCh:
			retryTimer = nil
			retryCh = nil
			if deliverLatest(ctx, defaultCallbackAttemptLimit) {
				backoff = retryBase
			} else if ctx.Err() == nil {
				backoff *= 2
				if backoff > retryMax {
					backoff = retryMax
				}
				retryTimer = time.NewTimer(backoff)
				retryCh = retryTimer.C
			}
		}
	}
}

func (r *Runner) pendingSnapshot() (api.PassthroughBootstrapStatus, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if !r.hasStatus || !r.hasPendingFlush || r.status.Sequence <= r.deliveredSeq {
		return api.PassthroughBootstrapStatus{}, false
	}
	return r.status, true
}

func (r *Runner) markDelivered(seq uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if seq > r.deliveredSeq {
		r.deliveredSeq = seq
	}
	if r.deliveredSeq >= r.sequence {
		r.hasPendingFlush = false
	}
}

func statusChanged(prev, next api.PassthroughBootstrapStatus) bool {
	return prev.Phase != next.Phase ||
		prev.Reason != next.Reason ||
		prev.ManagedByMaas != next.ManagedByMaas ||
		prev.DesiredNodes != next.DesiredNodes ||
		prev.ReadyNodes != next.ReadyNodes ||
		prev.Image != next.Image ||
		prev.Message != next.Message
}

func newInstanceID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
