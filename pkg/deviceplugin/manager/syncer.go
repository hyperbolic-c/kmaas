package manager

import (
	"context"
	"sync"
	"time"
)

// syncLoop periodically pulls ClusterDesiredState from DesiredStateSource (e.g., cross-cluster PG)
// and applies changes idempotently to ManagerModule with revision short-circuiting and backoff.
type syncLoop struct {
	mod *Module

	doneCh chan struct{}

	mu            sync.RWMutex
	hydrated      bool
	lastRevision  string
	lastSyncAt    time.Time
	lastSyncError string
}

func newSyncLoop(mod *Module) *syncLoop {
	return &syncLoop{
		mod:    mod,
		doneCh: make(chan struct{}),
	}
}

func (s *syncLoop) Run(ctx context.Context) {
	defer close(s.doneCh)
	if s.mod.opts.DesiredSource == nil {
		return
	}

	backoff := s.mod.opts.SyncInterval
	for {
		delay := s.mod.opts.SyncInterval
		if err := s.syncOnce(ctx); err != nil {
			s.mod.opts.Logger.Warnf("desired state pull sync failed (cluster=%q): %v", s.mod.opts.ClusterID, err)
			delay = backoff
			backoff *= 2
			if backoff > s.mod.opts.SyncMaxBackoff {
				backoff = s.mod.opts.SyncMaxBackoff
			}
		} else {
			backoff = s.mod.opts.SyncInterval
		}

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (s *syncLoop) Wait() {
	<-s.doneCh
}

func (s *syncLoop) syncOnce(ctx context.Context) error {
	// Step 1: Hydrate prior node switch statuses before applying any pulled tasks
	// so terminal historical TaskIDs are never re-executed after a manager restart.
	if err := s.ensureHydrated(ctx); err != nil {
		s.recordError(err)
		return err
	}

	s.mu.RLock()
	lastRev := s.lastRevision
	s.mu.RUnlock()

	desired, changed, err := s.mod.opts.DesiredSource.PullDesiredState(ctx, s.mod.opts.ClusterID, lastRev)
	if err != nil {
		s.recordError(err)
		return err
	}

	if !changed || desired == nil {
		s.recordSuccess(lastRev)
		return nil
	}

	effRev := desired.Revision
	if effRev == "" {
		effRev = desired.ComputeRevision()
	}
	if effRev != "" && effRev == lastRev {
		s.recordSuccess(lastRev)
		return nil
	}

	if err := s.mod.ApplyDesiredState(ctx, *desired); err != nil {
		s.recordError(err)
		return err
	}

	s.recordSuccess(effRev)
	return nil
}

func (s *syncLoop) ensureHydrated(ctx context.Context) error {
	s.mu.RLock()
	already := s.hydrated
	s.mu.RUnlock()
	if already {
		return nil
	}

	if s.mod.opts.StateHydrator != nil && s.mod.switchWorker != nil {
		statuses, err := s.mod.opts.StateHydrator.LoadNodeSwitchStatuses(ctx, s.mod.opts.ClusterID)
		if err != nil {
			return err
		}
		s.mod.switchWorker.HydrateStatuses(statuses)
	}

	s.mu.Lock()
	s.hydrated = true
	s.mu.Unlock()
	return nil
}

func (s *syncLoop) recordError(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastSyncError = err.Error()
}

func (s *syncLoop) recordSuccess(rev string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastRevision = rev
	s.lastSyncAt = s.mod.opts.Clock()
	s.lastSyncError = ""
}

func (s *syncLoop) Status() (revision string, lastSync time.Time, lastErr string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastRevision, s.lastSyncAt, s.lastSyncError
}
