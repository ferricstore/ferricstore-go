package ferricstore

import (
	"context"
	"errors"
	"sync"
	"time"
)

const defaultWorkerPollInterval = time.Second

// RunForever claims and handles batches until ctx is cancelled, and returns
// what it did. After an empty claim it waits interval before the next; 0 means
// one second.
//
//	ctx, stop := signal.NotifyContext(ctx, syscall.SIGTERM, os.Interrupt)
//	defer stop()
//	for {
//		_, err := worker.RunForever(ctx, time.Second)
//		if err == nil {
//			return nil // ctx was cancelled
//		}
//		slog.Error("the worker stopped", "error", err)
//		time.Sleep(time.Second)
//	}
//
// It also returns at the first error of the server or the connection, such as a
// lost lease or a restart, so call it in a loop as here. When ctx is cancelled
// the Flows it still holds wait until their lease runs out;
// [QueueWorkerHandle.Drain] hands them back at once.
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

// Start runs the worker in the background and returns a handle to stop it. It
// works as [QueueWorker.RunForever] does, and also ends at the first error of
// the server: [QueueWorkerHandle.Join] returns that.
//
//	running := worker.Start(context.Background(), time.Second)
//	stop := make(chan os.Signal, 1)
//	signal.Notify(stop, syscall.SIGTERM, os.Interrupt)
//	<-stop
//	totals, err := running.Drain(ferricstore.DrainOptions{Timeout: 20 * time.Second})
//	if err != nil {
//		return err
//	}
//	slog.Info("stopped", "completed", totals.Completed, "handed back", totals.Released)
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

// QueueWorkerHandle controls a worker that [QueueWorker.Start] started.
type QueueWorkerHandle struct {
	cancel func()
	done   chan struct{}
	drain  *workerDrain
	mu     sync.Mutex
	result QueueWorkerResult
	err    error
}

// Stop ends the worker now. The contexts of running handlers are cancelled, and
// the Flows it holds wait until their lease runs out. Prefer
// [QueueWorkerHandle.Drain] when you shut down.
func (h *QueueWorkerHandle) Stop() {
	h.cancel()
}

// Drain shuts the worker down without losing time: another worker can go on
// with its Flows at once.
//
// It claims no more. Flows whose handler has not started are handed back, and
// running handlers may finish. When the time is up their contexts are cancelled
// and their Flows handed back too; what such a handler still returns is not
// used. The totals are those of [QueueWorkerHandle.Join].
//
//	running := worker.Start(context.Background(), time.Second)
//	// later, when the process is asked to end:
//	totals, err := running.Drain(ferricstore.DrainOptions{Timeout: 5 * time.Second, Reason: "deploy"})
//	if err != nil {
//		return err
//	}
//	fmt.Println(totals.Released, "handed back")
//
// Start the worker with a context that the shutdown signal does not cancel, or
// there is nothing left to drain. It needs ferricstore2 0.2.11 or newer;
// FerricStore refuses to take Flows back, and they wait for the end of their
// lease.
func (h *QueueWorkerHandle) Drain(opt DrainOptions) (QueueWorkerResult, error) {
	if err := h.drain.run(opt, h.done); err != nil {
		return h.Stats(), err
	}
	return h.Join()
}

// Join waits until the worker has ended and returns what it did, and the error
// that ended it, if any.
func (h *QueueWorkerHandle) Join() (QueueWorkerResult, error) {
	<-h.done
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.result, h.err
}

// Stats returns what the worker has done so far, for a metrics page. It does
// not wait.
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

// RunForever claims and handles batches of each state in turn until ctx is
// cancelled, and returns what it did. When no state had work it waits interval
// before the next round; 0 means one second.
//
//	orders := workflow.Worker("orders-1", nil, ferricstore.WorkerOptions{Concurrency: 8})
//	done, err := orders.RunForever(ctx, time.Second)
//	if err != nil {
//		return err
//	}
//	fmt.Println(done.Applied, "steps done")
//
// It also returns at the first error of the server or the connection, so call
// it in a loop, as [QueueWorker.RunForever] shows.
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

// Start runs the worker in the background and returns a handle to stop it. It
// ends at the first error of the server, which [WorkflowWorkerHandle.Join]
// returns.
//
//	running := workflow.Worker("orders-1", nil, ferricstore.WorkerOptions{}).Start(context.Background(), time.Second)
//	defer running.Stop()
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

// WorkflowWorkerHandle controls a worker that [WorkflowWorker.Start] started.
type WorkflowWorkerHandle struct {
	cancel func()
	done   chan struct{}
	drain  *workerDrain
	mu     sync.Mutex
	result WorkflowWorkerResult
	err    error
}

// Stop ends the worker now. The contexts of running handlers are cancelled, and
// the Flows it holds wait until their lease runs out. Prefer
// [WorkflowWorkerHandle.Drain] when you shut down.
func (h *WorkflowWorkerHandle) Stop() {
	h.cancel()
}

// Drain shuts the worker down and hands its Flows back, so that another worker
// goes on with them at once. It works as [QueueWorkerHandle.Drain] does and has
// the same needs.
//
//	running := workflow.Worker("orders-1", nil, ferricstore.WorkerOptions{}).Start(context.Background(), time.Second)
//	// later, when the process is asked to end:
//	totals, err := running.Drain(ferricstore.DrainOptions{Reason: "deploy"})
//	if err != nil {
//		return err
//	}
//	fmt.Println(totals.Applied, "steps done,", totals.Released, "handed back")
func (h *WorkflowWorkerHandle) Drain(opt DrainOptions) (WorkflowWorkerResult, error) {
	if err := h.drain.run(opt, h.done); err != nil {
		return h.Stats(), err
	}
	return h.Join()
}

// Join waits until the worker has ended and returns what it did, and the error
// that ended it, if any.
func (h *WorkflowWorkerHandle) Join() (WorkflowWorkerResult, error) {
	<-h.done
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.result, h.err
}

// Stats returns what the worker has done so far, for a metrics page. It does
// not wait.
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
