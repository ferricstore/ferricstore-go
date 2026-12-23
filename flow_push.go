package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"sync"
)

var (
	// ErrFlowPushUnsupported is returned by OpenPushSubscription when the
	// server does not advertise flow_push_batch_v1 (ferricstore2 0.2.2 or
	// newer) or the client is not a single-node native client (NewClient or a
	// ferric:// URL).
	ErrFlowPushUnsupported = errors.New("ferricstore flow push delivery is unavailable")
	// ErrFlowPushClosed is returned once the subscription was closed with Close.
	ErrFlowPushClosed = errors.New("ferricstore flow push subscription is closed")
	// ErrFlowPushConnectionLost is returned once the connection that carried
	// the subscription closed. Open a new subscription to keep receiving jobs.
	ErrFlowPushConnectionLost = errors.New("ferricstore flow push subscription ended: its connection closed")
)

// PushSubscriptionOptions opens a credit-based push subscription (ADR-037).
type PushSubscriptionOptions struct {
	// Claim describes the jobs to push: Type and Worker are required; State,
	// PartitionKey or PartitionKeys, LeaseMS, Priority, ReclaimExpired,
	// ReclaimRatio, IncludeState, IncludeAttributes, PreferPartitions and
	// PreferWindowMS apply. Batches are at most MaxBatch jobs, so Limit and
	// BlockMS must stay unset, as must the options a compact claim cannot
	// carry (States, NowMS, Payload, PayloadMaxBytes, Values, ForkGroup and
	// ForkArm).
	Claim ClaimDueOptions
	// InitialCredits is how many jobs the server may push before the first
	// GrantCredits, 0 to 100,000.
	InitialCredits int
	// MaxBatch caps the jobs in one batch, 1 to 10,000.
	MaxBatch int
}

// FlowPushSubscription receives leased jobs the server pushes as credits
// allow. It lives on one connection: when that connection closes, Next
// returns ErrFlowPushConnectionLost after the batches already received.
type FlowPushSubscription struct {
	exec     *NativeExecutor
	conn     net.Conn
	id       uint64
	laneID   uint32
	layout   nativeCompactClaimLayout
	maxBatch int

	mu      sync.Mutex
	batches [][]ClaimedItem
	ended   bool
	err     error
	ready   chan struct{}
	done    chan struct{}
}

// OpenPushSubscription subscribes to jobs of opt.Claim.Type. The server leases
// up to InitialCredits jobs and pushes them in batches; GrantCredits lets it
// push more. Complete or fail each job as usual.
func (c *Client) OpenPushSubscription(ctx context.Context, opt PushSubscriptionOptions) (*FlowPushSubscription, error) {
	if err := validatePushSubscriptionOptions(opt); err != nil {
		return nil, err
	}
	native, ok := c.exec.(*NativeExecutor)
	if !ok {
		return nil, ErrFlowPushUnsupported
	}
	leaseMS, _ := claimLeaseAndLimit(opt.Claim)
	claim := compactClaimDuePayload(opt.Claim, leaseMS, opt.MaxBatch)
	return native.openPushSubscription(ctx, claim, uint32(opt.InitialCredits), opt.MaxBatch)
}

func validatePushSubscriptionOptions(opt PushSubscriptionOptions) error {
	if opt.MaxBatch < 1 || opt.MaxBatch > nativeFlowPushMaxBatch {
		return fmt.Errorf("flow push MaxBatch must be between 1 and %d", nativeFlowPushMaxBatch)
	}
	if opt.InitialCredits < 0 || opt.InitialCredits > nativeFlowPushMaxCredits {
		return fmt.Errorf("flow push InitialCredits must be between 0 and %d", nativeFlowPushMaxCredits)
	}
	claim := opt.Claim
	if claim.Limit != 0 || claim.BlockMS != nil {
		return errors.New("flow push batches are sized by MaxBatch: leave Claim.Limit and Claim.BlockMS unset")
	}
	claim.JobOnly = true
	if !claimDueCompactEligible(claim) {
		return errors.New("flow push claims cannot use States, NowMS, Payload, PayloadMaxBytes, Values, ForkGroup or ForkArm")
	}
	claim.Limit = opt.MaxBatch
	return validateClaimDueOptions(claim)
}

// ID is the subscription's id on its connection.
func (s *FlowPushSubscription) ID() uint64 { return s.id }

// Next returns the next pushed batch. It waits until a batch arrives, the
// subscription ends, or ctx is done. Batches already received come first; then
// it returns ErrFlowPushClosed after Close, ErrFlowPushConnectionLost after
// the connection closed, or the server's error (a NativeError) when the server
// ended the subscription.
func (s *FlowPushSubscription) Next(ctx context.Context) ([]ClaimedItem, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		s.mu.Lock()
		if len(s.batches) > 0 {
			batch := s.batches[0]
			s.batches[0] = nil
			s.batches = s.batches[1:]
			more := len(s.batches) > 0
			s.mu.Unlock()
			if more {
				s.signal()
			}
			return batch, nil
		}
		if s.ended {
			err := s.err
			s.mu.Unlock()
			return nil, err
		}
		s.mu.Unlock()
		select {
		case <-s.ready:
		case <-s.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// GrantCredits lets the server push credits more jobs. The grant is sent
// without a reply frame.
func (s *FlowPushSubscription) GrantCredits(ctx context.Context, credits int) error {
	if credits < 0 || uint64(credits) > math.MaxUint32 {
		return fmt.Errorf("flow push credits must be between 0 and %d", uint32(math.MaxUint32))
	}
	if credits == 0 {
		return nil
	}
	if err := s.endedErr(); err != nil {
		return err
	}
	return s.exec.sendNoReply(ctx, nativeOpFlowPushCredit, s.laneID, nativeFlowPushCreditBody(s.id, uint32(credits)), s.conn)
}

// Close unsubscribes. Jobs already leased stay leased until completed or
// expired; batches the server sends after this are dropped.
func (s *FlowPushSubscription) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()
	s.end(ErrFlowPushClosed)
	s.exec.push.remove(s.id)
	_, err := s.exec.requestOnPushConnection(ctx, nativeOpFlowPushUnsubscribe, s.laneID, nativeFlowPushUnsubscribeBody(s.id), s.conn)
	if isNativeReconnectableTransportError(err) {
		// The subscription ended with its connection.
		return nil
	}
	return err
}

func (s *FlowPushSubscription) endedErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return s.err
	}
	return nil
}

func (s *FlowPushSubscription) deliver(jobs []ClaimedItem) error {
	if len(jobs) > s.maxBatch {
		return fmt.Errorf("FLOW.PUSH.BATCH carried %d jobs, max batch is %d", len(jobs), s.maxBatch)
	}
	if _, err := claimedItemsFromNative(jobs, nil); err != nil {
		return err
	}
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return nil
	}
	s.batches = append(s.batches, jobs)
	s.mu.Unlock()
	s.signal()
	return nil
}

func (s *FlowPushSubscription) end(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return
	}
	s.ended = true
	s.err = err
	close(s.done)
}

func (s *FlowPushSubscription) signal() {
	select {
	case s.ready <- struct{}{}:
	default:
	}
}
