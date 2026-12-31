package ferricstore

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const pushCleanupUnsubscribeTimeout = 2 * time.Second

// nativePushRegistry holds the executor's open push subscriptions. A
// subscription belongs to the connection that carried its SUBSCRIBE and ends
// with it. During preference rotation two subscription IDs briefly map to the
// same FlowPushSubscription so already-delivered frames on the old ID are never
// dropped. Lock order: NativeExecutor.mu, then mu, then a subscription's mu.
type nativePushRegistry struct {
	mu     sync.Mutex
	subs   map[uint64]*FlowPushSubscription
	nextID atomic.Uint64
}

func (r *nativePushRegistry) addID(id uint64, sub *FlowPushSubscription) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.subs == nil {
		r.subs = make(map[uint64]*FlowPushSubscription)
	}
	r.subs[id] = sub
}

func (r *nativePushRegistry) remove(id uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.subs, id)
}

func (r *nativePushRegistry) removeSubscription(target *FlowPushSubscription) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, sub := range r.subs {
		if sub == target {
			delete(r.subs, id)
		}
	}
}

func (r *nativePushRegistry) lookup(id uint64) *FlowPushSubscription {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.subs[id]
}

// endConnection ends every subscription conn carried.
func (r *nativePushRegistry) endConnection(conn net.Conn) {
	r.mu.Lock()
	seen := make(map[*FlowPushSubscription]struct{})
	var ended []*FlowPushSubscription
	for id, sub := range r.subs {
		if sub.conn == conn {
			delete(r.subs, id)
			if _, ok := seen[sub]; !ok {
				seen[sub] = struct{}{}
				ended = append(ended, sub)
			}
		}
	}
	r.mu.Unlock()
	for _, sub := range ended {
		sub.end(ErrFlowPushConnectionLost)
	}
}

// deliverFrame routes an unsolicited FLOW.PUSH.BATCH frame. A frame for a
// subscription that is gone is dropped; its jobs wait out their leases.
func (r *nativePushRegistry) deliverFrame(value any) error {
	raw, ok := value.(nativeCompactRawReply)
	if !ok {
		return errors.New("ferricstore native FLOW.PUSH.BATCH frame is not compact")
	}
	id, err := nativeFlowPushFrameSubscription(raw)
	if err != nil {
		return err
	}
	sub := r.lookup(id)
	if sub == nil {
		return nil
	}
	frame, err := decodeNativeFlowPushFrame(raw, sub.layout)
	if err != nil {
		return err
	}
	if frame.terminated != nil {
		r.remove(id)
		sub.endFromServer(id, frame.terminated)
		return nil
	}
	return sub.deliver(id, frame.jobs)
}

func (e *NativeExecutor) openPushSubscription(
	ctx context.Context,
	claim nativeFlowClaimDuePayload,
	initialCredits uint32,
	maxBatch int,
) (*FlowPushSubscription, error) {
	ctx, release, err := e.beginPushRequest(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	if err := e.ensureConnectedLocked(ctx); err != nil {
		return nil, err
	}
	e.mu.Lock()
	conn := e.conn
	supported := e.advertisesCompactCodecLocked(nativeOpFlowPushBatch, nativeCodecFlowPushBatch)
	statesReadable := len(claim.preferStates) == 0 || e.claimStatePreference
	partitionsReadable := len(claim.preferPartitions) == 0 || e.claimPreference
	e.mu.Unlock()
	if conn == nil {
		return nil, ErrFlowPushConnectionLost
	}
	if !supported {
		return nil, ErrFlowPushUnsupported
	}
	if !statesReadable {
		return nil, ErrClaimStatePreferenceUnsupported
	}
	if !partitionsReadable {
		return nil, ErrClaimPreferenceUnsupported
	}
	if maxBatch < 1 || maxBatch > nativeFlowPushMaxBatch || initialCredits > nativeFlowPushMaxCredits {
		return nil, ErrFlowPushUnsupported
	}
	id := e.push.nextID.Add(1)
	bgCtx, bgCancel := context.WithCancel(context.Background())
	initialSub := &pushSubState{
		id:      id,
		credits: int(initialCredits),
		active:  true,
	}
	sub := &FlowPushSubscription{
		exec: e, conn: conn, id: id, laneID: e.nextDataLane(),
		layout: compactClaimLayout(claim.returnMode), maxBatch: maxBatch,
		baseClaim:               claim,
		maxDraining:             maxDrainingPushSubscriptions,
		active:                  initialSub,
		byID:                    map[uint64]*pushSubState{id: initialSub},
		draining:                make(map[uint64]*pushSubState),
		currentPreferPartitions: append([]string(nil), claim.preferPartitions...),
		currentPreferStates:     append([]string(nil), claim.preferStates...),
		ready:                   make(chan struct{}, 1),
		done:                    make(chan struct{}),
		bgCtx:                   bgCtx,
		bgCancel:                bgCancel,
	}
	// Register before sending: the server may push a batch before its reply.
	e.push.addID(id, sub)
	if !e.isCurrentConn(conn) {
		e.push.remove(id)
		sub.end(ErrFlowPushConnectionLost)
		return nil, ErrFlowPushConnectionLost
	}
	payload := nativeFlowPushSubscribePayload{
		subscriptionID: id, initialCredits: initialCredits, maxBatch: uint32(maxBatch), claim: claim,
	}
	_, err, _ = e.requestOnceOnConnection(ctx, nativeOpFlowPushSubscribe, sub.laneID, payload, nativeFlagCustomPayload, conn, true)
	if err == nil {
		return sub, nil
	}
	e.push.remove(id)
	sub.end(err)
	if e.shouldCleanupFailedSubscribe(err, conn) {
		// The outcome is unknown, so drop any subscription the server holds
		// using a fresh short-timeout background context.
		unsubscribeCtx, cancel := e.pushCleanupUnsubscribeContext()
		defer cancel()
		_ = e.writeNoReply(unsubscribeCtx, nativeOpFlowPushUnsubscribe, sub.laneID, nativeFlowPushUnsubscribeBody(id), conn)
	}
	return nil, err
}

// subscribeReplacementOnPushConnection opens a replacement subscription ID on
// sub's existing connection before the old subscription is switched to draining.
// The replacement is registered on both sub.byID and the connection push router
// before SUBSCRIBE is sent so unsolicited frames can never be dropped.
func (e *NativeExecutor) subscribeReplacementOnPushConnection(
	ctx context.Context,
	sub *FlowPushSubscription,
	claim nativeFlowClaimDuePayload,
	initialCredits uint32,
) (*pushSubState, error) {
	ctx, release, err := e.beginPushRequest(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	if sub.maxBatch < 1 || sub.maxBatch > nativeFlowPushMaxBatch || initialCredits > nativeFlowPushMaxCredits {
		return nil, ErrFlowPushUnsupported
	}
	e.mu.Lock()
	sameConn := e.conn == sub.conn
	statesReadable := len(claim.preferStates) == 0 || e.claimStatePreference
	partitionsReadable := len(claim.preferPartitions) == 0 || e.claimPreference
	e.mu.Unlock()
	if !sameConn {
		return nil, ErrFlowPushConnectionLost
	}
	if !statesReadable {
		return nil, ErrClaimStatePreferenceUnsupported
	}
	if !partitionsReadable {
		return nil, ErrClaimPreferenceUnsupported
	}
	newID := e.push.nextID.Add(1)
	newState := &pushSubState{
		id:      newID,
		credits: int(initialCredits),
	}
	sub.mu.Lock()
	if sub.ended {
		endErr := sub.err
		sub.mu.Unlock()
		return nil, endErr
	}
	if sub.byID == nil {
		sub.byID = make(map[uint64]*pushSubState)
	}
	sub.byID[newID] = newState
	sub.mu.Unlock()

	e.push.addID(newID, sub)
	if !e.isCurrentConn(sub.conn) {
		e.push.remove(newID)
		sub.removeSubState(newID)
		return nil, ErrFlowPushConnectionLost
	}
	if sub.isEnded() {
		e.push.remove(newID)
		sub.removeSubState(newID)
		return nil, sub.endErr()
	}
	payload := nativeFlowPushSubscribePayload{
		subscriptionID: newID, initialCredits: initialCredits, maxBatch: uint32(sub.maxBatch), claim: claim,
	}
	_, err, _ = e.requestOnceOnConnection(ctx, nativeOpFlowPushSubscribe, sub.laneID, payload, nativeFlagCustomPayload, sub.conn, true)
	if err == nil {
		return newState, nil
	}
	e.push.remove(newID)
	sub.removeSubState(newID)
	if e.shouldCleanupFailedSubscribe(err, sub.conn) {
		unsubscribeCtx, cancel := e.pushCleanupUnsubscribeContext()
		defer cancel()
		_ = e.writeNoReply(unsubscribeCtx, nativeOpFlowPushUnsubscribe, sub.laneID, nativeFlowPushUnsubscribeBody(newID), sub.conn)
	}
	return nil, err
}

func (e *NativeExecutor) shouldCleanupFailedSubscribe(err error, conn net.Conn) bool {
	var notSent *commandNotSentError
	var refused NativeError
	return !errors.As(err, &notSent) &&
		!errors.As(err, &refused) &&
		!isNativeReconnectableTransportError(err) &&
		e.isCurrentConn(conn)
}

func (e *NativeExecutor) pushCleanupUnsubscribeContext() (context.Context, context.CancelFunc) {
	timeout := pushCleanupUnsubscribeTimeout
	if e.opts.Timeout > 0 && e.opts.Timeout < timeout {
		timeout = e.opts.Timeout
	}
	return context.WithTimeout(context.Background(), timeout)
}

// requestOnPushConnection sends a request on the connection that carries a
// subscription and waits for its reply.
func (e *NativeExecutor) requestOnPushConnection(ctx context.Context, opcode uint16, laneID uint32, body []byte, conn net.Conn) (any, error) {
	ctx, release, err := e.beginPushRequest(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	value, err, _ := e.requestOnceOnConnection(ctx, opcode, laneID, body, nativeFlagCustomPayload, conn, true)
	return value, err
}

// sendNoReply sends a FLAG_NO_REPLY request on conn; the server answers
// nothing, not even an error.
func (e *NativeExecutor) sendNoReply(ctx context.Context, opcode uint16, laneID uint32, body []byte, conn net.Conn) error {
	ctx, release, err := e.beginPushRequest(ctx)
	if err != nil {
		return err
	}
	defer release()
	err = e.writeNoReply(ctx, opcode, laneID, body, conn)
	if errors.Is(err, errNativeConnectionUnavailable) {
		return ErrFlowPushConnectionLost
	}
	return err
}

func (e *NativeExecutor) writeNoReply(ctx context.Context, opcode uint16, laneID uint32, body []byte, conn net.Conn) error {
	written, err := e.writeRequest(ctx, opcode, laneID, e.nextRequestID(), body, nativeFlagCustomPayload|nativeFlagNoReply, conn, true)
	if err == nil {
		return nil
	}
	var notSent *commandNotSentError
	if !errors.As(err, &notSent) && written != nil {
		// A partly written frame leaves the stream unusable.
		e.closeConnAndFailPendingIfCurrent(written, err)
	}
	return err
}

// beginPushRequest takes the session gate and request slot and bounds ctx by
// the executor timeout. Call release when done.
func (e *NativeExecutor) beginPushRequest(ctx context.Context) (context.Context, func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := e.sessionGate.readLock(ctx); err != nil {
		return nil, nil, markCommandNotSent(err)
	}
	if err := e.beginRequest(); err != nil {
		e.sessionGate.readUnlock()
		return nil, nil, markCommandNotSent(err)
	}
	requestCtx, cancel := nativeContextWithBudget(ctx, e.opts.Timeout, nativeRequestBudget{})
	return requestCtx, func() {
		if cancel != nil {
			cancel()
		}
		e.endRequest()
		e.sessionGate.readUnlock()
	}, nil
}

func (e *NativeExecutor) isCurrentConn(conn net.Conn) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.conn == conn
}

func (e *NativeExecutor) advertisesCompactCodecLocked(opcode uint16, codec nativeCompactCodec) bool {
	return e.responseCodecs.negotiated && e.responseCodecs.byOpcode[opcode] == codec
}
