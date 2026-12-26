package ferricstore

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"sync"
	"time"
)

const (
	firstServerPause   = 100 * time.Millisecond
	longestServerPause = 5 * time.Second
)

// lostTheServer reports whether the server could not be asked, or not now: a
// later try may work. An error that joins several is one only when each is.
func lostTheServer(err error) bool {
	if err == nil {
		return false
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		parts := joined.Unwrap()
		for _, part := range parts {
			if !lostTheServer(part) {
				return false
			}
		}
		return len(parts) > 0
	}
	if refused := new(GovernanceError); errors.As(err, &refused) {
		return refused.Reason == GovernanceUnavailable
	}
	if native, ok := nativeErrorValue(err); ok {
		retryable, _ := nativeErrorField(native.Value, "retryable").(bool)
		return retryable || nativeErrorHasKind(native, nativeStatusBusy, "busy") ||
			nativeErrorHasKind(native, nativeStatusReroute, "reroute")
	}
	var answer *HTTPError
	if errors.As(err, &answer) && answer != nil {
		return lostTheHTTPServer(answer)
	}
	var network net.Error
	return errors.As(err, &network) ||
		isNativeReconnectableTransportError(err) ||
		errors.Is(err, errNativeGoAwayDrainTimeout) ||
		errors.Is(err, errNativeClientQueueFull) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.ErrClosedPipe)
}

func lostTheHTTPServer(err *HTTPError) bool {
	switch err.Code {
	case "closed", "invalid_request", "request_too_large", "too_many_commands", "response_too_large", "invalid_response":
		return false
	}
	return err.Retryable || err.StatusCode == 0 || err.StatusCode == http.StatusRequestTimeout ||
		err.StatusCode == http.StatusTooManyRequests || err.StatusCode >= http.StatusInternalServerError
}

// isClosed reports whether the client was closed, so that nothing it is asked
// can work any more.
func (c *Client) isClosed() bool {
	switch exec := c.exec.(type) {
	case *NativeExecutor:
		exec.mu.Lock()
		defer exec.mu.Unlock()
		return exec.isClosed
	case *TopologyNativeExecutor:
		exec.mu.Lock()
		defer exec.mu.Unlock()
		return exec.closed
	default:
		return false
	}
}

// isLocalEncodeFailure reports whether err was a local codec, wire-encoding, or
// payload-size failure: trying again with the same value would end the same
// way. Pre-send auth, backpressure, and closed-client errors return false.
func isLocalEncodeFailure(err error) bool {
	if err == nil || isOnlyContextError(err) || lostTheServer(err) {
		return false
	}
	var encodeErr *localEncodeError
	if errors.As(err, &encodeErr) {
		return true
	}
	var limitErr nativeEncodeLimitError
	if errors.As(err, &limitErr) {
		return true
	}
	var refused *HTTPError
	return errors.As(err, &refused) && refused != nil && refused.StatusCode == 0 && refused.Code == "request_too_large"
}

// isUnstorableOutcomeFailure reports whether err was caused by what a workflow
// handler returned — either an encoding/payload-size failure or an invalid
// outcome (such as priority on a FIFO state or invalid transition/spawn
// options). Pre-send auth, backpressure, and closed-client errors return false
// so they never fail healthy Flows.
func isUnstorableOutcomeFailure(err error) bool {
	if isLocalEncodeFailure(err) {
		return true
	}
	if err == nil || isOnlyContextError(err) || lostTheServer(err) {
		return false
	}
	var outcomeErr *localOutcomeError
	return errors.As(err, &outcomeErr)
}

// withStorableError has store keep what went wrong: the text and the type of
// err, only the text when the codec refuses that, or else nothing.
func withStorableError(ctx context.Context, err error, store func(context.Context, any) error) error {
	var stored error
	for _, payload := range []any{errorPayload(err), err.Error(), nil} {
		stored = store(ctx, payload)
		if !isLocalEncodeFailure(stored) {
			return stored
		}
	}
	return stored
}

// settlement counts what became of the Flows of one claim. A Flow that another
// worker took over is only counted; any other refusal is kept until all Flows
// had their turn.
type settlement struct {
	mu       sync.Mutex
	lost     int
	lostErr  error
	refusal  error
	handler  error
	released int
}

// refused notes that the server did not take what a worker wanted for one Flow.
func (s *settlement) refused(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if leaseGone(err.Error()) && !errors.Is(err, ErrDurableMutationUncertain) {
		s.lost++
		if s.lostErr == nil {
			s.lostErr = err
		}
		return
	}
	if s.refusal == nil || (isOnlyContextError(s.refusal) && !isOnlyContextError(err)) {
		s.refusal = err
	}
}

// handlerFailed notes an error that must end the worker, with
// [ErrorPolicyReturn].
func (s *settlement) handlerFailed(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.handler == nil {
		s.handler = err
	}
}

// gaveBack counts Flows that were handed back.
func (s *settlement) gaveBack(flows int, err error) {
	s.mu.Lock()
	s.released += flows
	s.mu.Unlock()
	s.refused(err)
}

// turn is what a worker's loop did in one round.
type turn struct {
	claimed int
	err     error
	// final is set when err must end the worker, as a handler returned it.
	final bool
}

// outcome ends the settlement of a claim: it warns about the lost Flows and
// returns the error of the round.
func (s *settlement) outcome(logger *slog.Logger, worker string) (lost, released int, err error, final bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lost > 0 {
		workerLogger(logger).Warn("ferricstore: a worker no longer held Flows when it was done with them",
			"worker", worker, "flows", s.lost, "error", s.lostErr)
	}
	if s.handler != nil {
		return s.lost, s.released, s.handler, true
	}
	return s.lost, s.released, s.refusal, false
}

func workerLogger(logger *slog.Logger) *slog.Logger {
	if logger == nil {
		return slog.Default()
	}
	return logger
}

// workerLoop has a worker claim and handle batches until it is told to stop.
type workerLoop struct {
	client   *Client
	worker   string
	logger   *slog.Logger
	interval time.Duration
	drain    *workerDrain
	round    func() turn

	reached bool
	pause   time.Duration
}

// run returns nil when ctx was cancelled or the worker drained, and otherwise
// the error that ended the worker.
func (l *workerLoop) run(ctx context.Context) error {
	if l.interval <= 0 {
		l.interval = defaultWorkerPollInterval
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-l.drain.beginning():
			return nil
		default:
		}
		done := l.round()
		if done.err == nil || done.claimed > 0 {
			l.reached = true
			l.pause = 0
		}
		wait := l.interval
		switch {
		case done.err != nil:
			if ctx.Err() != nil && !errors.Is(done.err, ErrDurableMutationUncertain) &&
				(!l.drain.draining() || isOnlyContextError(done.err)) {
				return nil
			}
			if ctx.Err() != nil || l.drain.draining() || !l.goesOnAfter(done) {
				return done.err
			}
			wait = l.pause
		case done.claimed > 0:
			continue
		}
		if !sleepOrDone(ctx, l.drain.beginning(), wait) {
			return nil
		}
	}
}

// goesOnAfter sets the pause after a round that lost the server; each in a row
// is longer. A worker that has not reached the server yet ends: its address may
// be wrong.
func (l *workerLoop) goesOnAfter(done turn) bool {
	if done.final || !l.reached || !lostTheServer(done.err) || l.client.isClosed() {
		return false
	}
	l.pause = min(max(2*l.pause, firstServerPause), longestServerPause)
	workerLogger(l.logger).Warn("ferricstore: a worker lost the server and asks again",
		"worker", l.worker, "pause", l.pause, "error", done.err)
	return true
}

// claimWithinLimit claims up to opt.Limit Flows, or as many as may run. The
// server gives a claim of a state with a running limit all it asks for or
// nothing, and its refusal does not say how much room there is: so this tries
// the whole limit, and then a single Flow. It returns no Flows and no error when
// there is no room at all.
func claimWithinLimit(ctx context.Context, client *Client, opt ClaimDueOptions) (jobs []FlowRecord, calls int, err error) {
	sizes := []int{opt.Limit}
	for calls = 0; calls < len(sizes); {
		opt.Limit = sizes[calls]
		calls++
		jobs, err = client.ClaimDue(ctx, opt)
		if err == nil {
			return jobs, calls, nil
		}
		var refused *GovernanceError
		if !errors.As(err, &refused) || refused.Reason != GovernanceLimitExhausted {
			return nil, calls, err
		}
		if calls > 1 {
			continue
		}
		if limit := asInt64(refused.Details["limit"]); limit > 1 && limit <= math.MaxInt32 && limit < int64(opt.Limit) {
			sizes = append(sizes, int(limit))
		}
		if opt.Limit > 1 {
			sizes = append(sizes, 1)
		}
	}
	return nil, calls, nil
}
