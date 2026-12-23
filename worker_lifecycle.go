package ferricstore

import (
	"context"
	"errors"
	"sync"
	"time"
)

const defaultWorkerPollInterval = time.Second

func (w *QueueWorker) RunForever(ctx context.Context, interval time.Duration) (QueueWorkerResult, error) {
	ctx = normalizeWorkerContext(ctx)
	if interval <= 0 {
		interval = defaultWorkerPollInterval
	}
	var total QueueWorkerResult
	for {
		select {
		case <-ctx.Done():
			return total, nil
		default:
		}
		result, err := w.RunOnce(ctx)
		total.add(result)
		if err != nil {
			if ctx.Err() != nil && !errors.Is(err, ErrDurableMutationUncertain) {
				return total, nil
			}
			return total, err
		}
		if result.Claimed > 0 {
			continue
		}
		if !sleepOrDone(ctx, nil, interval) {
			return total, nil
		}
	}
}

func (w *QueueWorker) Start(ctx context.Context, interval time.Duration) *QueueWorkerHandle {
	ctx = normalizeWorkerContext(ctx)
	ctx, cancel := context.WithCancel(ctx)
	handle := &QueueWorkerHandle{cancel: cancel, done: make(chan struct{}), drain: newWorkerDrain()}
	go func() {
		defer close(handle.done)
		if interval <= 0 {
			interval = defaultWorkerPollInterval
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-handle.drain.begun:
				return
			default:
			}
			result, err := w.runOnce(ctx, handle.drain)
			handle.add(result)
			if err != nil {
				if ctx.Err() != nil && !errors.Is(err, ErrDurableMutationUncertain) && (!handle.drain.draining() || isOnlyContextError(err)) {
					return
				}
				handle.setError(err)
				return
			}
			if result.Claimed > 0 {
				continue
			}
			if !sleepOrDone(ctx, handle.drain.begun, interval) {
				return
			}
		}
	}()
	return handle
}

// QueueWorkerHandle controls a started worker.
type QueueWorkerHandle struct {
	cancel func()
	done   chan struct{}
	drain  *workerDrain
	mu     sync.Mutex
	result QueueWorkerResult
	err    error
}

// Stop cancels the worker's context, and with it running handlers and their
// settlement. Drain hands the Flows back instead.
func (h *QueueWorkerHandle) Stop() {
	h.cancel()
}

// Drain stops the worker and hands back every Flow it does not finish in time.
//
// No more Flows are claimed. Claimed Flows whose handler has not started are
// released at once, and running handlers may finish. When the time is up,
// handler contexts are canceled and those Flows released too; what such a
// handler still returns is ignored. It returns the worker's totals as Join
// does. Start the worker with a context that the shutdown signal does not
// cancel. Releasing needs ferricstore2 0.2.11 or newer.
func (h *QueueWorkerHandle) Drain(opt DrainOptions) (QueueWorkerResult, error) {
	if err := h.drain.run(opt, h.done); err != nil {
		return h.Stats(), err
	}
	return h.Join()
}

func (h *QueueWorkerHandle) Join() (QueueWorkerResult, error) {
	<-h.done
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.result, h.err
}

func (h *QueueWorkerHandle) Stats() QueueWorkerResult {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.result
}

func (h *QueueWorkerHandle) add(result QueueWorkerResult) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.result.add(result)
}

func (h *QueueWorkerHandle) setError(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.err == nil {
		h.err = err
	}
}

func (r *QueueWorkerResult) add(other QueueWorkerResult) {
	r.Claimed += other.Claimed
	r.Completed += other.Completed
	r.Retried += other.Retried
	r.Failed += other.Failed
	r.ClaimCalls += other.ClaimCalls
	r.Released += other.Released
}

func (w *WorkflowWorker) RunForever(ctx context.Context, interval time.Duration) (WorkflowWorkerResult, error) {
	ctx = normalizeWorkerContext(ctx)
	if interval <= 0 {
		interval = defaultWorkerPollInterval
	}
	var total WorkflowWorkerResult
	for {
		select {
		case <-ctx.Done():
			return total, nil
		default:
		}
		result, err := w.RunOnce(ctx)
		total.add(result)
		if err != nil {
			if ctx.Err() != nil && !errors.Is(err, ErrDurableMutationUncertain) {
				return total, nil
			}
			return total, err
		}
		if result.Claimed > 0 {
			continue
		}
		if !sleepOrDone(ctx, nil, interval) {
			return total, nil
		}
	}
}

func (w *WorkflowWorker) Start(ctx context.Context, interval time.Duration) *WorkflowWorkerHandle {
	ctx = normalizeWorkerContext(ctx)
	ctx, cancel := context.WithCancel(ctx)
	handle := &WorkflowWorkerHandle{cancel: cancel, done: make(chan struct{}), drain: newWorkerDrain()}
	go func() {
		defer close(handle.done)
		if interval <= 0 {
			interval = defaultWorkerPollInterval
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-handle.drain.begun:
				return
			default:
			}
			result, err := w.runOnce(ctx, handle.drain)
			handle.add(result)
			if err != nil {
				if ctx.Err() != nil && !errors.Is(err, ErrDurableMutationUncertain) && (!handle.drain.draining() || isOnlyContextError(err)) {
					return
				}
				handle.setError(err)
				return
			}
			if result.Claimed > 0 {
				continue
			}
			if !sleepOrDone(ctx, handle.drain.begun, interval) {
				return
			}
		}
	}()
	return handle
}

// WorkflowWorkerHandle controls a started worker.
type WorkflowWorkerHandle struct {
	cancel func()
	done   chan struct{}
	drain  *workerDrain
	mu     sync.Mutex
	result WorkflowWorkerResult
	err    error
}

// Stop cancels the worker's context, and with it running handlers and their
// settlement. Drain hands the Flows back instead.
func (h *WorkflowWorkerHandle) Stop() {
	h.cancel()
}

// Drain stops the worker and hands back every Flow it does not finish in time.
//
// No more Flows are claimed. Claimed Flows whose handler has not started are
// released at once, and running handlers may finish. When the time is up,
// handler contexts are canceled and those Flows released too; what such a
// handler still returns is ignored. It returns the worker's totals as Join
// does. Start the worker with a context that the shutdown signal does not
// cancel. Releasing needs ferricstore2 0.2.11 or newer.
func (h *WorkflowWorkerHandle) Drain(opt DrainOptions) (WorkflowWorkerResult, error) {
	if err := h.drain.run(opt, h.done); err != nil {
		return h.Stats(), err
	}
	return h.Join()
}

func (h *WorkflowWorkerHandle) Join() (WorkflowWorkerResult, error) {
	<-h.done
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.result, h.err
}

func (h *WorkflowWorkerHandle) Stats() WorkflowWorkerResult {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.result
}

func (h *WorkflowWorkerHandle) add(result WorkflowWorkerResult) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.result.add(result)
}

func (h *WorkflowWorkerHandle) setError(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.err == nil {
		h.err = err
	}
}

func (r *WorkflowWorkerResult) add(other WorkflowWorkerResult) {
	r.Claimed += other.Claimed
	r.Applied += other.Applied
	r.ClaimCalls += other.ClaimCalls
	r.Released += other.Released
}

func sleepOrDone(ctx context.Context, draining <-chan struct{}, interval time.Duration) bool {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-draining:
		return false
	case <-timer.C:
		return true
	}
}

func normalizeWorkerContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func isOnlyContextError(err error) bool {
	var drainErr *drainReleaseError
	if err == nil || errors.Is(err, ErrDurableMutationUncertain) || errors.As(err, &drainErr) {
		return false
	}
	for current := err; current != nil; current = errors.Unwrap(current) {
		if joined, ok := current.(interface{ Unwrap() []error }); ok {
			errs := joined.Unwrap()
			if len(errs) == 0 {
				return false
			}
			for _, inner := range errs {
				if !isOnlyContextError(inner) {
					return false
				}
			}
			return true
		}
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
