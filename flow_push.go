package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"sync"
	"time"
)

// How a push subscription can end or fail to start.
var (
	// ErrFlowPushUnsupported means that this client or server cannot push. It
	// needs ferricstore2 0.2.2 or newer and a native client for a single node,
	// from [NewClient] or a ferric:// URL. Use a [QueueWorker] instead.
	ErrFlowPushUnsupported = errors.New("ferricstore flow push delivery is unavailable")
	// ErrFlowPushClosed is what [FlowPushSubscription.Next] returns after
	// [FlowPushSubscription.Close].
	ErrFlowPushClosed = errors.New("ferricstore flow push subscription is closed")
	// ErrFlowPushConnectionLost means that the connection of the subscription
	// broke. Open a new subscription to go on. Jobs that were pushed and not
	// finished come back when their lease runs out.
	ErrFlowPushConnectionLost = errors.New("ferricstore flow push subscription ended: its connection closed")
)

// PushSubscriptionOptions says which jobs a push subscription gets, and how
// many at a time. See [Client.OpenPushSubscription].
//
//	options := ferricstore.PushSubscriptionOptions{
//		Claim:          ferricstore.ClaimDueOptions{Type: "thumbnail", Worker: "gpu-1", LeaseMS: 60_000},
//		InitialCredits: 200, // jobs that may be under way
//		MaxBatch:       50,
//	}
type PushSubscriptionOptions struct {
	// Claim describes the jobs, as for [Client.ClaimJobs]. Type and Worker are
	// required. State, PartitionKey or PartitionKeys, LeaseMS, Priority,
	// ReclaimExpired, ReclaimRatio, IncludeState, IncludeAttributes,
	// PreferPartitions and PreferWindowMS may be set. Leave the others out:
	// with Limit, BlockMS, States, NowMS, Payload, PayloadMaxBytes, Values,
	// ForkGroup or ForkArm the subscription is refused.
	Claim ClaimDueOptions
	// InitialCredits is how many jobs the server may push before the first
	// [FlowPushSubscription.GrantCredits], 0 to 100,000.
	InitialCredits int
	// MaxBatch is the most jobs in one batch, 1 to 10,000.
	MaxBatch int
	// OnLoginExpiring is called once when a self-renewing temporary login
	// reaches its MAX ceiling or is revoked or expired and the subscription
	// stops receiving new jobs. Leave nil if you do not need a notification.
	//
	//	options := ferricstore.PushSubscriptionOptions{
	//		Claim:          ferricstore.ClaimDueOptions{Type: "thumbnail", Worker: "gpu-1"},
	//		InitialCredits: 20,
	//		MaxBatch:       10,
	//		OnLoginExpiring: func(event ferricstore.LoginExpiringEvent) {
	//			slog.Info("push login expiring", "username", event.Username, "reason", event.Reason)
	//		},
	//	}
	//	_ = options
	OnLoginExpiring func(LoginExpiringEvent)
}

// FlowPushSubscription receives jobs that the server sends as soon as they are
// due, already claimed for you. It lives on one connection and ends with it.
// Make one with [Client.OpenPushSubscription].
type FlowPushSubscription struct {
	exec     *NativeExecutor
	conn     net.Conn
	id       uint64
	laneID   uint32
	layout   nativeCompactClaimLayout
	maxBatch int

	mu          sync.Mutex
	batches     [][]ClaimedItem
	ended       bool
	err         error
	ready       chan struct{}
	done        chan struct{}
	loginKeeper *workerLoginKeeper
}

// OpenPushSubscription has the server send jobs as they become due, instead of
// being asked for them. Use it for many short jobs, or when a job must start
// within milliseconds. For most work a [QueueWorker] is simpler: it also reads
// payloads, retries, and goes on after a lost connection.
//
// You decide how many jobs may be under way: the server sends as many as you
// gave credits for, and more only after [FlowPushSubscription.GrantCredits].
//
//	subscription, err := client.OpenPushSubscription(ctx, ferricstore.PushSubscriptionOptions{
//		Claim:          ferricstore.ClaimDueOptions{Type: "thumbnail", Worker: "gpu-1", LeaseMS: 60_000},
//		InitialCredits: 200,
//		MaxBatch:       50,
//	})
//	if err != nil {
//		return err
//	}
//	defer subscription.Close(context.Background())
//	for {
//		batch, err := subscription.Next(ctx)
//		if err != nil {
//			return err
//		}
//		// make the thumbnails here
//		if _, err := client.CompleteMany(ctx, ferricstore.CompleteManyOptions{Items: batch}); err != nil {
//			return err
//		}
//		if err := subscription.GrantCredits(ctx, len(batch)); err != nil {
//			return err
//		}
//	}
//
// The jobs come without payload: read it with [Client.Get] when you need it.
// Each holds a lease of LeaseMS from the moment it was sent, so do not ask for
// more than you can finish in that time. It needs ferricstore2 0.2.2 or newer
// and gives [ErrFlowPushUnsupported] elsewhere.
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
	sub, err := native.openPushSubscription(ctx, claim, uint32(opt.InitialCredits), opt.MaxBatch)
	if err != nil {
		return nil, err
	}
	if c.needsWorkerLoginKeeper() {
		keeper := newWorkerLoginKeeper(c, c.configuredUsername(), opt.OnLoginExpiring, nil, sub.drainForLoginExpiry, loginKeeperConfig{})
		sub.attachLoginKeeper(keeper)
	}
	return sub, nil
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

// ID returns the number of the subscription on its connection, for logs.
func (s *FlowPushSubscription) ID() uint64 { return s.id }

// Next returns the next batch of jobs, and waits until there is one or ctx is
// done. Finish each job as usual, with [Client.CompleteMany], [Client.Retry] or
// [Client.Fail].
//
//	subscription, err := client.OpenPushSubscription(ctx, ferricstore.PushSubscriptionOptions{
//		Claim:          ferricstore.ClaimDueOptions{Type: "thumbnail", Worker: "gpu-1"},
//		InitialCredits: 10, MaxBatch: 10,
//	})
//	if err != nil {
//		return err
//	}
//	batch, err := subscription.Next(ctx)
//	if errors.Is(err, ferricstore.ErrFlowPushConnectionLost) {
//		slog.Warn("open a new subscription")
//	}
//	for _, job := range batch {
//		fmt.Println(job.ID)
//	}
//
// Batches that have arrived come first, also after the end. Then the error says
// why it ended: [ErrFlowPushClosed], [ErrFlowPushConnectionLost], or what the
// server answered.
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

// GrantCredits lets the server send that many more jobs. Call it after you have
// finished a batch, with the size of the batch, and the number of jobs under
// way stays the same.
//
//	subscription, err := client.OpenPushSubscription(ctx, ferricstore.PushSubscriptionOptions{
//		Claim: ferricstore.ClaimDueOptions{Type: "thumbnail", Worker: "gpu-1"}, MaxBatch: 10,
//	})
//	if err != nil {
//		return err
//	}
//	// nothing comes before this, because InitialCredits is 0
//	err = subscription.GrantCredits(ctx, 10)
//
// The server does not answer it: an error that comes later is returned by
// [FlowPushSubscription.Next].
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

// Close ends the subscription. Jobs you already have stay yours until their
// lease runs out, so finish them or hand them back with [Client.ReleaseMany].
// Closing twice is fine.
//
//	subscription, err := client.OpenPushSubscription(ctx, ferricstore.PushSubscriptionOptions{
//		Claim:          ferricstore.ClaimDueOptions{Type: "thumbnail", Worker: "gpu-1"},
//		InitialCredits: 10, MaxBatch: 10,
//	})
//	if err != nil {
//		return err
//	}
//	defer subscription.Close(context.Background()) // ctx may be cancelled by then
func (s *FlowPushSubscription) Close(ctx context.Context) error {
	s.mu.Lock()
	keeper := s.loginKeeper
	if s.ended {
		s.mu.Unlock()
		if keeper != nil && !keeper.isTriggered() {
			keeper.stop()
		}
		return nil
	}
	s.mu.Unlock()
	s.end(ErrFlowPushClosed)
	if keeper != nil && !keeper.isTriggered() {
		keeper.stop()
	}
	s.exec.push.remove(s.id)
	_, err := s.exec.requestOnPushConnection(ctx, nativeOpFlowPushUnsubscribe, s.laneID, nativeFlowPushUnsubscribeBody(s.id), s.conn)
	if isNativeReconnectableTransportError(err) {
		// The subscription ended with its connection.
		return nil
	}
	return err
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
	close(s.done)
	s.mu.Unlock()
	s.exec.push.remove(s.id)
	unsubCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _ = s.exec.requestOnPushConnection(unsubCtx, nativeOpFlowPushUnsubscribe, s.laneID, nativeFlowPushUnsubscribeBody(s.id), s.conn)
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
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.ended = true
	s.err = err
	keeper := s.loginKeeper
	close(s.done)
	s.mu.Unlock()
	keeper.stopAsync()
}

func (s *FlowPushSubscription) signal() {
	select {
	case s.ready <- struct{}{}:
	default:
	}
}
