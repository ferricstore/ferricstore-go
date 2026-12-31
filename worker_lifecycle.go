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
//	done, err := worker.RunForever(ctx, time.Second)
//	if err != nil {
//		return err
//	}
//	fmt.Println(done.Completed, "done") // ctx was cancelled
//
// When the server is gone for a while, the worker says so to the Logger of its
// options and asks again, first after 100 milliseconds and later every 5
// seconds. It returns an error that trying again does not help: a wrong
// password, a server that it never reached, or the error of a handler with
// [ErrorPolicyReturn].
//
// When ctx is cancelled the Flows it still holds wait until their lease runs
// out; [QueueWorkerHandle.Drain] hands them back at once.
func (w *QueueWorker) RunForever(ctx context.Context, interval time.Duration) (QueueWorkerResult, error) {
	ctx = normalizeWorkerContext(ctx)
	var drain *workerDrain
	var login *workerLoginKeeper
	if w.client.needsWorkerLoginKeeper() {
		drain = newWorkerDrain()
		login = startWorkerLoginKeeper(w.client, w.Options.OnLoginExpiring, w.Options.Logger, func() {
			drain.beginGraceful("login_expiring")
		})
		defer login.stop()
	}
	var pool *workerPoolKeeper
	if w.Options.WorkerPool != nil {
		if _, err := w.Options.withDefaults(); err != nil {
			return QueueWorkerResult{}, err
		}
		var err error
		pool, err = startWorkerPoolKeeper(ctx, w.client, w.Worker, *w.Options.WorkerPool, w.Options.Logger, nil)
		if err != nil {
			return QueueWorkerResult{}, err
		}
		defer pool.stopAndLeave()
	}
	var total QueueWorkerResult
	loop := w.loop(interval, drain, func() turn {
		result, done := w.runOnce(ctx, drain, login, pool)
		total.add(result)
		return done
	})
	err := loop.run(ctx)
	return total, err
}

func (w *QueueWorker) loop(interval time.Duration, drain *workerDrain, round func() turn) *workerLoop {
	return &workerLoop{
		client: w.client, worker: w.Worker, logger: w.Options.Logger,
		interval: interval, drain: drain, round: round,
	}
}

// Start runs the worker in the background and returns a handle to stop it. It
// works as [QueueWorker.RunForever] does; [QueueWorkerHandle.Join] returns the
// error that ended it.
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
		login := startWorkerLoginKeeper(w.client, w.Options.OnLoginExpiring, w.Options.Logger, func() {
			handle.drain.beginGraceful("login_expiring")
		})
		defer login.stop()
		var pool *workerPoolKeeper
		if w.Options.WorkerPool != nil {
			if _, err := w.Options.withDefaults(); err != nil {
				handle.setError(err)
				return
			}
			var err error
			pool, err = startWorkerPoolKeeper(ctx, w.client, w.Worker, *w.Options.WorkerPool, w.Options.Logger, nil)
			if err != nil {
				handle.setError(err)
				return
			}
			defer pool.stopAndLeave()
		}
		loop := w.loop(interval, handle.drain, func() turn {
			result, done := w.runOnce(ctx, handle.drain, login, pool)
			handle.add(result)
			return done
		})
		handle.setError(loop.run(ctx))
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
	r.Lost += other.Lost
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
// It goes on after a lost server, and returns the same errors, as
// [QueueWorker.RunForever] does.
func (w *WorkflowWorker) RunForever(ctx context.Context, interval time.Duration) (WorkflowWorkerResult, error) {
	ctx = normalizeWorkerContext(ctx)
	var drain *workerDrain
	var login *workerLoginKeeper
	if w.workflow != nil && w.workflow.client.needsWorkerLoginKeeper() {
		drain = newWorkerDrain()
		login = startWorkerLoginKeeper(w.workflow.client, w.Options.OnLoginExpiring, w.Options.Logger, func() {
			drain.beginGraceful("login_expiring")
		})
		defer login.stop()
	}
	var pool *workerPoolKeeper
	if w.workflow != nil && w.Options.WorkerPool != nil {
		if _, err := w.Options.withDefaults(); err != nil {
			return WorkflowWorkerResult{}, err
		}
		var err error
		pool, err = startWorkerPoolKeeper(ctx, w.workflow.client, w.Worker, *w.Options.WorkerPool, w.Options.Logger, nil)
		if err != nil {
			return WorkflowWorkerResult{}, err
		}
		defer pool.stopAndLeave()
	}
	var total WorkflowWorkerResult
	loop := w.loop(interval, drain, func() turn {
		result, done := w.runOnce(ctx, drain, login, pool)
		total.add(result)
		return done
	})
	err := loop.run(ctx)
	return total, err
}

func (w *WorkflowWorker) loop(interval time.Duration, drain *workerDrain, round func() turn) *workerLoop {
	return &workerLoop{
		client: w.workflow.client, worker: w.Worker, logger: w.Options.Logger,
		interval: interval, drain: drain, round: round,
	}
}

// Start runs the worker in the background and returns a handle to stop it. It
// works as [WorkflowWorker.RunForever] does; [WorkflowWorkerHandle.Join] returns
// the error that ended it.
//
//	running := workflow.Worker("orders-1", nil, ferricstore.WorkerOptions{}).Start(context.Background(), time.Second)
//	defer running.Stop()
func (w *WorkflowWorker) Start(ctx context.Context, interval time.Duration) *WorkflowWorkerHandle {
	ctx = normalizeWorkerContext(ctx)
	ctx, cancel := context.WithCancel(ctx)
	handle := &WorkflowWorkerHandle{cancel: cancel, done: make(chan struct{}), drain: newWorkerDrain()}
	go func() {
		defer close(handle.done)
		var login *workerLoginKeeper
		if w.workflow != nil {
			login = startWorkerLoginKeeper(w.workflow.client, w.Options.OnLoginExpiring, w.Options.Logger, func() {
				handle.drain.beginGraceful("login_expiring")
			})
			defer login.stop()
		}
		var pool *workerPoolKeeper
		if w.workflow != nil && w.Options.WorkerPool != nil {
			if _, err := w.Options.withDefaults(); err != nil {
				handle.setError(err)
				return
			}
			var err error
			pool, err = startWorkerPoolKeeper(ctx, w.workflow.client, w.Worker, *w.Options.WorkerPool, w.Options.Logger, nil)
			if err != nil {
				handle.setError(err)
				return
			}
			defer pool.stopAndLeave()
		}
		loop := w.loop(interval, handle.drain, func() turn {
			result, done := w.runOnce(ctx, handle.drain, login, pool)
			handle.add(result)
			return done
		})
		handle.setError(loop.run(ctx))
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
	r.Lost += other.Lost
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
