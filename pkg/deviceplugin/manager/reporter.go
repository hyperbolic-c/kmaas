package manager

import (
	"context"
	"sync"
	"time"

	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/deviceplugin"
)

const reportAttemptTimeout = 10 * time.Second

type pendingBootstrap struct {
	status       api.PassthroughBootstrapStatus
	seq          uint64
	deliveredSeq uint64
}

type pendingUpgrade struct {
	status       api.PluginUpgradeStatus
	seq          uint64
	deliveredSeq uint64
}

type pendingSwitch struct {
	status       api.SwitchStatus
	seq          uint64
	deliveredSeq uint64
}

type pendingDeviceStack struct {
	status       api.NodeDeviceStackStatus
	seq          uint64
	deliveredSeq uint64
}

// coalescingReporter decouples local Kubernetes reconciliation from remote PG/control-plane
// status reporting. Latest snapshots per entity key are coalesced without dropping terminal
// updates, retried with bounded exponential backoff, and flushed once on graceful shutdown.
type coalescingReporter struct {
	sink            ObservedStateSink
	logger          deviceplugin.Logger
	retryBase       time.Duration
	retryMax        time.Duration
	shutdownTimeout time.Duration

	wakeCh chan struct{}
	doneCh chan struct{}

	mu          sync.Mutex
	seqGen      uint64
	bootstrap   *pendingBootstrap
	upgrade     *pendingUpgrade
	switches    map[string]*pendingSwitch
	deviceStack map[string]*pendingDeviceStack
	lastErr     string
}

func newCoalescingReporter(
	sink ObservedStateSink,
	logger deviceplugin.Logger,
	retryBase, retryMax, shutdownTimeout time.Duration,
) *coalescingReporter {
	return &coalescingReporter{
		sink:            sink,
		logger:          logger,
		retryBase:       retryBase,
		retryMax:        retryMax,
		shutdownTimeout: shutdownTimeout,
		wakeCh:          make(chan struct{}, 1),
		doneCh:          make(chan struct{}),
		switches:        make(map[string]*pendingSwitch),
		deviceStack:     make(map[string]*pendingDeviceStack),
	}
}

func (r *coalescingReporter) EnqueueBootstrap(st api.PassthroughBootstrapStatus) {
	r.mu.Lock()
	r.seqGen++
	if r.bootstrap == nil {
		r.bootstrap = &pendingBootstrap{}
	}
	r.bootstrap.status = st
	r.bootstrap.seq = r.seqGen
	r.mu.Unlock()
	r.wake()
}

func (r *coalescingReporter) EnqueueUpgrade(st api.PluginUpgradeStatus) {
	r.mu.Lock()
	r.seqGen++
	if r.upgrade == nil {
		r.upgrade = &pendingUpgrade{}
	}
	r.upgrade.status = st
	r.upgrade.seq = r.seqGen
	r.mu.Unlock()
	r.wake()
}

func (r *coalescingReporter) EnqueueSwitch(st api.SwitchStatus) {
	if st.NodeName == "" {
		return
	}
	r.mu.Lock()
	r.seqGen++
	entry, ok := r.switches[st.NodeName]
	if !ok {
		entry = &pendingSwitch{}
		r.switches[st.NodeName] = entry
	}
	entry.status = st
	entry.seq = r.seqGen
	r.mu.Unlock()
	r.wake()
}

func (r *coalescingReporter) EnqueueDeviceStack(st api.NodeDeviceStackStatus) {
	if st.NodeName == "" {
		return
	}
	r.mu.Lock()
	r.seqGen++
	entry, ok := r.deviceStack[st.NodeName]
	if !ok {
		entry = &pendingDeviceStack{}
		r.deviceStack[st.NodeName] = entry
	}
	entry.status = st
	entry.seq = r.seqGen
	r.mu.Unlock()
	r.wake()
}

func (r *coalescingReporter) LastError() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastErr
}

func (r *coalescingReporter) wake() {
	select {
	case r.wakeCh <- struct{}{}:
	default:
	}
}

// Run processes queued status snapshots until stopCh is closed, then executes one
// bounded shutdown flush to deliver any remaining terminal snapshots.
func (r *coalescingReporter) Run(stopCh <-chan struct{}) {
	defer close(r.doneCh)

	backoff := r.retryBase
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

	for {
		select {
		case <-stopCh:
			stopTimer()
			flushCtx, cancel := context.WithTimeout(context.Background(), r.shutdownTimeout)
			_ = r.flushPending(flushCtx)
			cancel()
			return

		case <-r.wakeCh:
			stopTimer()
			backoff = r.retryBase
			runCtx, cancel := context.WithTimeout(context.Background(), reportAttemptTimeout)
			allOK := r.flushPending(runCtx)
			cancel()
			if !allOK {
				retryTimer = time.NewTimer(backoff)
				retryCh = retryTimer.C
			}

		case <-retryCh:
			retryTimer = nil
			retryCh = nil
			runCtx, cancel := context.WithTimeout(context.Background(), reportAttemptTimeout)
			allOK := r.flushPending(runCtx)
			cancel()
			if allOK {
				backoff = r.retryBase
			} else {
				backoff *= 2
				if backoff > r.retryMax {
					backoff = r.retryMax
				}
				retryTimer = time.NewTimer(backoff)
				retryCh = retryTimer.C
			}
		}
	}
}

func (r *coalescingReporter) Wait() {
	<-r.doneCh
}

func (r *coalescingReporter) flushPending(ctx context.Context) bool {
	if r.sink == nil {
		return true
	}

	type batch struct {
		hasBoot  bool
		boot     api.PassthroughBootstrapStatus
		bootSeq  uint64
		hasUpg   bool
		upg      api.PluginUpgradeStatus
		upgSeq   uint64
		switches []struct {
			node string
			st   api.SwitchStatus
			seq  uint64
		}
		stacks []struct {
			node string
			st   api.NodeDeviceStackStatus
			seq  uint64
		}
	}

	var b batch
	r.mu.Lock()
	if r.bootstrap != nil && r.bootstrap.seq > r.bootstrap.deliveredSeq {
		b.hasBoot = true
		b.boot = r.bootstrap.status
		b.bootSeq = r.bootstrap.seq
	}
	if r.upgrade != nil && r.upgrade.seq > r.upgrade.deliveredSeq {
		b.hasUpg = true
		b.upg = r.upgrade.status
		b.upgSeq = r.upgrade.seq
	}
	for node, item := range r.switches {
		if item.seq > item.deliveredSeq {
			b.switches = append(b.switches, struct {
				node string
				st   api.SwitchStatus
				seq  uint64
			}{node: node, st: item.status, seq: item.seq})
		}
	}
	for node, item := range r.deviceStack {
		if item.seq > item.deliveredSeq {
			b.stacks = append(b.stacks, struct {
				node string
				st   api.NodeDeviceStackStatus
				seq  uint64
			}{node: node, st: item.status, seq: item.seq})
		}
	}
	r.mu.Unlock()

	allOK := true
	var lastErr string

	if b.hasBoot {
		if err := r.sink.ReportPassthroughBootstrap(ctx, b.boot); err != nil {
			allOK = false
			lastErr = err.Error()
			r.logger.Warnf("report passthrough bootstrap status failed: %v", err)
		} else {
			r.mu.Lock()
			if r.bootstrap != nil && b.bootSeq > r.bootstrap.deliveredSeq {
				r.bootstrap.deliveredSeq = b.bootSeq
			}
			r.mu.Unlock()
		}
	}

	if b.hasUpg {
		if err := r.sink.ReportPluginUpgrade(ctx, b.upg); err != nil {
			allOK = false
			lastErr = err.Error()
			r.logger.Warnf("report plugin upgrade status failed: %v", err)
		} else {
			r.mu.Lock()
			if r.upgrade != nil && b.upgSeq > r.upgrade.deliveredSeq {
				r.upgrade.deliveredSeq = b.upgSeq
			}
			r.mu.Unlock()
		}
	}

	for _, item := range b.switches {
		if err := r.sink.ReportNodeSwitchStatus(ctx, item.st); err != nil {
			allOK = false
			lastErr = err.Error()
			r.logger.Warnf("report node switch status for %q failed: %v", item.node, err)
		} else {
			r.mu.Lock()
			if cur := r.switches[item.node]; cur != nil && item.seq > cur.deliveredSeq {
				cur.deliveredSeq = item.seq
			}
			r.mu.Unlock()
		}
	}

	for _, item := range b.stacks {
		if err := r.sink.ReportNodeDeviceStack(ctx, item.st); err != nil {
			allOK = false
			lastErr = err.Error()
			r.logger.Warnf("report node device stack status for %q failed: %v", item.node, err)
		} else {
			r.mu.Lock()
			if cur := r.deviceStack[item.node]; cur != nil && item.seq > cur.deliveredSeq {
				cur.deliveredSeq = item.seq
			}
			r.mu.Unlock()
		}
	}

	r.mu.Lock()
	if allOK {
		r.lastErr = ""
	} else if lastErr != "" {
		r.lastErr = lastErr
	}
	r.mu.Unlock()

	return allOK
}
