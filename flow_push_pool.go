package ferricstore

import (
	"context"
	"errors"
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

// enqueuePoolAssigned coalesces pool partition updates onto a single background
// worker goroutine so the heartbeat loop never stalls waiting on draining slots.
func (s *FlowPushSubscription) enqueuePoolAssigned(assigned []string) {
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.poolAssigned = append([]string(nil), assigned...)
	s.poolUpdatePending = true
	if s.poolUpdateRunning {
		s.mu.Unlock()
		return
	}
	s.poolUpdateRunning = true
	s.bgWG.Add(1)
	s.mu.Unlock()
	go s.runPoolUpdates()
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
		waitCtx := s.bgCtx
		if waitCtx == nil {
			waitCtx = context.Background()
		}
		if err := s.waitForSwitchSlotLocked(waitCtx); err != nil {
			s.mu.Lock()
			s.poolUpdateRunning = false
			s.mu.Unlock()
			return
		}
		s.poolUpdatePending = false
		assigned := append([]string(nil), s.poolAssigned...)
		s.mu.Unlock()

		rotCtx, cancel := context.WithTimeout(context.Background(), pushRotateTimeout)
		err := s.rotatePoolAssigned(rotCtx, assigned)
		cancel()
		if errors.Is(err, context.DeadlineExceeded) {
			s.mu.Lock()
			if !s.ended && !s.poolUpdatePending {
				effective := capAssignedPartitions(s.poolAssigned, len(s.currentPreferStates))
				if !slices.Equal(effective, s.currentPreferPartitions) {
					s.poolUpdatePending = true
				}
			}
			s.mu.Unlock()
		}
	}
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
