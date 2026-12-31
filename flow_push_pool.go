package ferricstore

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"
)

func (s *FlowPushSubscription) collectUnsubscribeTargetsLocked() (*pushSubState, []*pushSubState) {
	var activeToUnsub *pushSubState
	if s.active != nil && !s.active.closedByServer && !s.active.unsubscribing {
		s.active.unsubscribing = true
		activeToUnsub = s.active
	}
	var drainingToUnsub []*pushSubState
	for _, sub := range s.draining {
		if sub != nil && !sub.closedByServer && !sub.unsubscribing {
			sub.unsubscribing = true
			drainingToUnsub = append(drainingToUnsub, sub)
		}
	}
	return activeToUnsub, drainingToUnsub
}

func (s *FlowPushSubscription) waitBackgroundTasks(ctx context.Context) {
	done := make(chan struct{})
	go func() {
		s.bgWG.Wait()
		close(done)
	}()
	waitCtx, cancel := context.WithTimeout(context.Background(), pushRotateTimeout)
	defer cancel()
	select {
	case <-done:
	case <-ctx.Done():
	case <-waitCtx.Done():
	}
}

func (s *FlowPushSubscription) attachPoolKeeper(pool *workerPoolKeeper) {
	if pool == nil {
		return
	}
	s.mu.Lock()
	ended := s.ended
	if !ended {
		s.poolKeeper = pool
	}
	s.mu.Unlock()
	if ended {
		pool.stopAndLeave()
		return
	}
	pool.setOnChange(s.enqueuePoolAssigned)
	// Pick up any partition change that happened between initial heartbeat and attach.
	s.enqueuePoolAssigned(pool.assignedSnapshot())
}

// enqueuePoolAssigned reconciles adopted pool partitions against the push
// subscription's actually applied partitions on a single background goroutine
// so the heartbeat loop never stalls waiting on draining slots.
func (s *FlowPushSubscription) enqueuePoolAssigned(assigned []string) {
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.poolAssigned = append([]string(nil), assigned...)
	if s.poolUpdateRunning {
		s.poolUpdatePending = true
		s.mu.Unlock()
		return
	}
	effective := capAssignedPartitions(s.poolAssigned, len(s.currentPreferStates))
	if slices.Equal(effective, s.currentPreferPartitions) {
		s.poolSwitchFailureLogged = false
		s.mu.Unlock()
		return
	}
	s.poolUpdatePending = true
	s.poolUpdateRunning = true
	s.bgWG.Add(1)
	s.mu.Unlock()
	go s.runPoolUpdates()
}

func (s *FlowPushSubscription) poolSwitchTimeout() time.Duration {
	if s.poolRotateTimeout > 0 {
		return s.poolRotateTimeout
	}
	return pushRotateTimeout
}

func (s *FlowPushSubscription) poolLoggerLocked() *slog.Logger {
	if s.logger != nil {
		return s.logger
	}
	if s.poolKeeper != nil {
		return s.poolKeeper.logger
	}
	return nil
}

func (s *FlowPushSubscription) poolIdentityLocked() (poolName, workerName string) {
	if s.poolKeeper != nil {
		return s.poolKeeper.pool, s.poolKeeper.worker
	}
	return "", ""
}

func (s *FlowPushSubscription) runPoolUpdates() {
	defer s.bgWG.Done()
	for {
		s.mu.Lock()
		if s.ended || !s.poolUpdatePending {
			s.poolUpdateRunning = false
			s.mu.Unlock()
			return
		}
		effective := capAssignedPartitions(s.poolAssigned, len(s.currentPreferStates))
		if slices.Equal(effective, s.currentPreferPartitions) {
			s.poolSwitchFailureLogged = false
			s.poolUpdatePending = false
			s.poolUpdateRunning = false
			s.mu.Unlock()
			return
		}
		waitParent := s.bgCtx
		if waitParent == nil {
			waitParent = context.Background()
		}
		attemptCtx, cancel := context.WithTimeout(waitParent, s.poolSwitchTimeout())
		if err := s.waitForSwitchSlotLocked(attemptCtx); err != nil {
			cancel()
			s.handlePoolSwitchFailure(err)
			return
		}
		s.poolUpdatePending = false
		assigned := append([]string(nil), s.poolAssigned...)
		effective = capAssignedPartitions(assigned, len(s.currentPreferStates))
		if slices.Equal(effective, s.currentPreferPartitions) {
			s.poolSwitchFailureLogged = false
			s.poolUpdateRunning = false
			s.mu.Unlock()
			cancel()
			return
		}
		s.mu.Unlock()

		err := s.rotatePoolAssigned(attemptCtx, assigned)
		cancel()
		if err != nil {
			s.handlePoolSwitchFailure(err)
			return
		}
		s.mu.Lock()
		s.poolSwitchFailureLogged = false
		s.mu.Unlock()
	}
}

func (s *FlowPushSubscription) handlePoolSwitchFailure(err error) {
	s.mu.Lock()
	s.poolUpdatePending = false
	s.poolUpdateRunning = false
	ended := s.ended || (s.bgCtx != nil && s.bgCtx.Err() != nil)
	var shouldLog bool
	var logger *slog.Logger
	var poolName, workerName string
	if !ended && !s.poolSwitchFailureLogged {
		s.poolSwitchFailureLogged = true
		shouldLog = true
		logger = s.poolLoggerLocked()
		poolName, workerName = s.poolIdentityLocked()
	}
	s.mu.Unlock()
	if shouldLog {
		workerLogger(logger).Warn(
			"ferricstore: push subscription pool preference switch failed; keeping active subscription until next heartbeat",
			"pool", poolName,
			"worker", workerName,
			"reason", pushSwitchErrorReason(err),
		)
	}
}

// pushSwitchErrorReason maps a push switch error to a fixed label so raw
// transport or client errors (which CodeQL traces from client credentials)
// are never written directly to logs.
func pushSwitchErrorReason(err error) string {
	if err == nil {
		return "none"
	}
	if errors.Is(err, ErrFlowPushConnectionLost) {
		return "connection_lost"
	}
	if errors.Is(err, ErrFlowPushClosed) {
		return "closed"
	}
	if errors.Is(err, ErrFlowPushUnsupported) ||
		errors.Is(err, ErrClaimPreferenceUnsupported) ||
		errors.Is(err, ErrClaimStatePreferenceUnsupported) {
		return "unsupported"
	}
	return workerHeartbeatErrorReason(err)
}

func (s *FlowPushSubscription) rotatePoolAssigned(ctx context.Context, assigned []string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.switchMu.Lock()
	defer s.switchMu.Unlock()

	s.mu.Lock()
	if s.ended {
		err := s.err
		s.mu.Unlock()
		return err
	}
	states := append([]string(nil), s.currentPreferStates...)
	s.mu.Unlock()

	effective := capAssignedPartitions(assigned, len(states))
	if err := validateClaimPreferenceWithStates(effective, states, s.baseClaim.preferWindowMS, s.filterSt, nil); err != nil {
		return err
	}
	return s.rotateLocked(ctx, effective, states)
}

func (s *FlowPushSubscription) attachLoginKeeper(keeper *workerLoginKeeper) {
	if keeper == nil {
		return
	}
	s.mu.Lock()
	ended := s.ended
	if !ended {
		s.loginKeeper = keeper
	}
	s.mu.Unlock()
	if ended {
		keeper.stop()
		return
	}
	keeper.start()
}

func (s *FlowPushSubscription) drainForLoginExpiry() {
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.ended = true
	s.err = ErrFlowPushClosed
	pool := s.poolKeeper
	bgCancel := s.bgCancel
	close(s.done)
	s.notifySlotWaitersLocked()
	activeToUnsub, drainingToUnsub := s.collectUnsubscribeTargetsLocked()
	s.mu.Unlock()
	if bgCancel != nil {
		bgCancel()
	}
	if pool != nil {
		pool.stopAsync()
	}
	if activeToUnsub != nil {
		s.unsubscribeSubSync(activeToUnsub)
	}
	for _, old := range drainingToUnsub {
		s.unsubscribeSubSync(old)
	}
	waitCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	s.waitBackgroundTasks(waitCtx)
	cancel()
	if s.exec != nil {
		s.exec.push.removeSubscription(s)
	}
	if pool != nil {
		pool.leaveBestEffort()
	}
}
