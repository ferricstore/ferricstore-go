package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
)

// pushSubState tracks credit conservation and lifecycle state for a single
// server-side subscription ID belonging to a FlowPushSubscription.
type pushSubState struct {
	id             uint64
	credits        int // initial + confirmedGranted - delivered; may go negative while inFlightGrants > 0
	inFlightGrants int
	active         bool
	closedByServer bool
	unsubscribing  bool
	serverErr      error
}

func (s *FlowPushSubscription) drainingLimit() int {
	if s.maxDraining > 0 {
		return s.maxDraining
	}
	return maxDrainingPushSubscriptions
}

func (s *FlowPushSubscription) isEnded() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ended
}

func (s *FlowPushSubscription) endErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *FlowPushSubscription) removeSubState(id uint64) {
	s.mu.Lock()
	delete(s.byID, id)
	delete(s.draining, id)
	s.notifySlotWaitersLocked()
	s.mu.Unlock()
}

func (s *FlowPushSubscription) notifySlotWaitersLocked() {
	if s.slotChanged != nil {
		close(s.slotChanged)
		s.slotChanged = nil
	}
}

func (s *FlowPushSubscription) slotWaitChLocked() <-chan struct{} {
	if s.slotChanged == nil {
		s.slotChanged = make(chan struct{})
	}
	return s.slotChanged
}

// waitForSwitchSlotLocked blocks until either the active subscription needs no
// draining slot or a draining slot is free. Caller must hold s.mu. On nil
// return s.mu remains held; on error s.mu is unlocked.
func (s *FlowPushSubscription) waitForSwitchSlotLocked(ctx context.Context) error {
	limit := s.drainingLimit()
	for {
		if s.ended {
			err := s.err
			s.mu.Unlock()
			return err
		}
		active := s.active
		needsDrainingSlot := active != nil && !active.closedByServer && (active.credits > 0 || active.inFlightGrants > 0)
		if !needsDrainingSlot || len(s.draining) < limit {
			return nil
		}
		waitCh := s.slotWaitChLocked()
		doneCh := s.done
		s.mu.Unlock()
		select {
		case <-waitCh:
		case <-doneCh:
			s.mu.Lock()
			err := s.err
			s.mu.Unlock()
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
		s.mu.Lock()
	}
}

func (s *FlowPushSubscription) rotateLocked(ctx context.Context, preferPartitions, preferStates []string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.ended {
		err := s.err
		s.mu.Unlock()
		return err
	}
	if slices.Equal(preferPartitions, s.currentPreferPartitions) && slices.Equal(preferStates, s.currentPreferStates) {
		s.mu.Unlock()
		return nil
	}
	if err := s.waitForSwitchSlotLocked(ctx); err != nil {
		return err
	}
	if slices.Equal(preferPartitions, s.currentPreferPartitions) && slices.Equal(preferStates, s.currentPreferStates) {
		s.mu.Unlock()
		return nil
	}
	claim := s.baseClaim
	claim.preferPartitions = append([]string(nil), preferPartitions...)
	claim.preferStates = append([]string(nil), preferStates...)
	s.mu.Unlock()

	// Subscribe the replacement with 0 initial credits FIRST, registered on the
	// connection push router before SUBSCRIBE is sent.
	newSub, err := s.exec.subscribeReplacementOnPushConnection(ctx, s, claim, 0)
	if err != nil {
		return err
	}

	var unsubOldNow *pushSubState
	s.mu.Lock()
	if s.ended {
		delete(s.byID, newSub.id)
		endErr := s.err
		s.mu.Unlock()
		s.unsubscribeSubSync(newSub)
		return endErr
	}
	if newSub.closedByServer {
		delete(s.byID, newSub.id)
		closedErr := newSub.serverErr
		s.mu.Unlock()
		if closedErr == nil {
			closedErr = ErrFlowPushConnectionLost
		}
		return closedErr
	}
	old := s.active
	if old != nil {
		old.active = false
	}
	newSub.active = true
	s.active = newSub
	s.id = newSub.id
	s.currentPreferPartitions = claim.preferPartitions
	s.currentPreferStates = claim.preferStates
	s.poolSwitchFailureLogged = false
	if old != nil && !old.closedByServer && !old.unsubscribing {
		if old.inFlightGrants == 0 && old.credits <= 0 {
			old.unsubscribing = true
			unsubOldNow = old
		} else {
			if s.draining == nil {
				s.draining = make(map[uint64]*pushSubState)
			}
			s.draining[old.id] = old
		}
	}
	s.mu.Unlock()

	if unsubOldNow != nil {
		s.unsubscribeSubSync(unsubOldNow)
	}
	return nil
}

func (s *FlowPushSubscription) grantCredits(ctx context.Context, credits int) error {
	if credits <= 0 {
		return nil
	}
	if uint64(credits) > math.MaxUint32 {
		return fmt.Errorf("flow push credits must be between 0 and %d", uint32(math.MaxUint32))
	}
	remaining := credits
	for remaining > 0 {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		s.mu.Lock()
		if s.ended {
			err := s.err
			s.mu.Unlock()
			return err
		}
		target := s.active
		if target == nil {
			s.mu.Unlock()
			return ErrFlowPushClosed
		}
		targetID := target.id
		target.inFlightGrants++
		s.mu.Unlock()

		grantAmount := remaining
		if grantAmount < 0 || uint64(grantAmount) > math.MaxUint32 {
			return fmt.Errorf("flow push credits must be between 0 and %d", uint32(math.MaxUint32))
		}
		err := s.sendGrant(ctx, targetID, uint32(grantAmount))

		var toUnsub *pushSubState
		retryAmount := 0
		s.mu.Lock()
		target.inFlightGrants--
		if err == nil {
			target.credits += grantAmount
			if target.closedByServer {
				if target.credits > 0 && !s.ended {
					retryAmount = target.credits
					target.credits -= retryAmount
				}
				if target.inFlightGrants == 0 {
					delete(s.byID, target.id)
				}
			} else if target.active {
				if target.inFlightGrants == 0 && target.credits <= 0 {
					s.notifySlotWaitersLocked()
				}
			} else if _, isDraining := s.draining[target.id]; isDraining && !s.ended && !target.unsubscribing && target.inFlightGrants == 0 && target.credits <= 0 {
				target.unsubscribing = true
				s.bgWG.Add(1)
				toUnsub = target
			}
		} else {
			var refused NativeError
			if errors.As(err, &refused) && !s.ended && !target.active && isClosedOrUnknownPushSubError(refused) {
				retryAmount = grantAmount
				if target.closedByServer {
					if target.inFlightGrants == 0 {
						delete(s.byID, target.id)
					}
				} else if _, isDraining := s.draining[target.id]; isDraining && !target.unsubscribing && target.inFlightGrants == 0 && target.credits <= 0 {
					target.unsubscribing = true
					s.bgWG.Add(1)
					toUnsub = target
				}
				err = nil
			} else if target.closedByServer {
				if target.inFlightGrants == 0 {
					delete(s.byID, target.id)
				}
			} else if target.active {
				if target.inFlightGrants == 0 && target.credits <= 0 {
					s.notifySlotWaitersLocked()
				}
			} else if _, isDraining := s.draining[target.id]; isDraining && !s.ended && !target.unsubscribing && target.inFlightGrants == 0 && target.credits <= 0 {
				target.unsubscribing = true
				s.bgWG.Add(1)
				toUnsub = target
			}
		}
		s.mu.Unlock()

		if toUnsub != nil {
			go s.runAsyncUnsubscribe(toUnsub)
		}
		if err != nil {
			return err
		}
		if retryAmount > 0 {
			remaining = retryAmount
			continue
		}
		return nil
	}
	return nil
}

func (s *FlowPushSubscription) sendGrant(ctx context.Context, subID uint64, credits uint32) error {
	if s.sendGrantFn != nil {
		return s.sendGrantFn(ctx, subID, credits)
	}
	return s.exec.sendNoReply(ctx, nativeOpFlowPushCredit, s.laneID, nativeFlowPushCreditBody(subID, credits), s.conn)
}

func isClosedOrUnknownPushSubError(err NativeError) bool {
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unknown") ||
		strings.Contains(msg, "closed") ||
		strings.Contains(msg, "not found") ||
		strings.Contains(msg, "unsubscribed")
}

func (s *FlowPushSubscription) deliver(id uint64, jobs []ClaimedItem) error {
	if len(jobs) > s.maxBatch {
		return fmt.Errorf("FLOW.PUSH.BATCH carried %d jobs, max batch is %d", len(jobs), s.maxBatch)
	}
	if _, err := claimedItemsFromNative(jobs, nil); err != nil {
		return err
	}
	var toUnsub *pushSubState
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return nil
	}
	if sub := s.byID[id]; sub != nil {
		sub.credits -= len(jobs)
		if sub.active {
			if sub.inFlightGrants == 0 && sub.credits <= 0 {
				s.notifySlotWaitersLocked()
			}
		} else if _, isDraining := s.draining[id]; isDraining && !sub.closedByServer && !sub.unsubscribing && sub.inFlightGrants == 0 && sub.credits <= 0 {
			sub.unsubscribing = true
			s.bgWG.Add(1)
			toUnsub = sub
		}
	}
	s.batches = append(s.batches, jobs)
	s.mu.Unlock()
	s.signal()
	if toUnsub != nil {
		go s.runAsyncUnsubscribe(toUnsub)
	}
	return nil
}

func (s *FlowPushSubscription) endFromServer(id uint64, err error) {
	var transfer int
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	sub := s.byID[id]
	if sub == nil {
		s.mu.Unlock()
		return
	}
	sub.closedByServer = true
	sub.serverErr = err
	if sub.active {
		s.mu.Unlock()
		s.end(err)
		return
	}
	delete(s.draining, id)
	if sub.inFlightGrants == 0 {
		delete(s.byID, id)
	}
	if sub.credits > 0 {
		transfer = sub.credits
		sub.credits -= transfer
		s.bgWG.Add(1)
	}
	s.notifySlotWaitersLocked()
	s.mu.Unlock()

	if transfer > 0 {
		go s.runAsyncGrantCredits(transfer)
	}
}

func (s *FlowPushSubscription) end(err error) {
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.ended = true
	s.err = err
	keeper := s.loginKeeper
	pool := s.poolKeeper
	bgCancel := s.bgCancel
	close(s.done)
	s.notifySlotWaitersLocked()
	s.mu.Unlock()
	if bgCancel != nil {
		bgCancel()
	}
	keeper.stopAsync()
	pool.stopAsync()
}

func (s *FlowPushSubscription) runAsyncUnsubscribe(target *pushSubState) {
	defer s.bgWG.Done()
	s.unsubscribeSubSync(target)
}

func (s *FlowPushSubscription) unsubscribeSubSync(target *pushSubState) {
	if target == nil {
		return
	}
	unsubCtx, cancel := context.WithTimeout(context.Background(), pushRotateTimeout)
	defer cancel()
	if s.unsubscribeFn != nil {
		_ = s.unsubscribeFn(unsubCtx, target.id)
	} else if s.exec != nil {
		_, _ = s.exec.requestOnPushConnection(unsubCtx, nativeOpFlowPushUnsubscribe, s.laneID, nativeFlowPushUnsubscribeBody(target.id), s.conn)
	}
	if s.exec != nil {
		s.exec.push.remove(target.id)
	}
	s.mu.Lock()
	delete(s.draining, target.id)
	if target.inFlightGrants == 0 {
		delete(s.byID, target.id)
	}
	s.notifySlotWaitersLocked()
	s.mu.Unlock()
}

func (s *FlowPushSubscription) runAsyncGrantCredits(transfer int) {
	defer s.bgWG.Done()
	parent := s.bgCtx
	if parent == nil {
		parent = context.Background()
	}
	grantCtx, cancel := context.WithTimeout(parent, pushRotateTimeout)
	defer cancel()
	_ = s.grantCredits(grantCtx, transfer)
}

func (s *FlowPushSubscription) signal() {
	select {
	case s.ready <- struct{}{}:
	default:
	}
}
