package ferricstore

import (
	"context"
	"errors"
	"sync"
	"time"
)

// defaultDrainTimeout is under the 30 seconds that Kubernetes and most spot
// notices give.
const defaultDrainTimeout = 25 * time.Second

// DrainOptions says how a worker hands its Flows back.
type DrainOptions struct {
	// Timeout is how long running handlers may take to finish; zero means 25 seconds.
	Timeout time.Duration
	// Reason is kept in the history of each Flow handed back, at most 64
	// bytes; empty means "drain".
	Reason string
}

func (opt DrainOptions) normalized() (DrainOptions, error) {
	if opt.Timeout < 0 {
		return opt, errors.New("drain timeout must be non-negative")
	}
	if opt.Timeout == 0 {
		opt.Timeout = defaultDrainTimeout
	}
	if opt.Reason == "" {
		opt.Reason = "drain"
	}
	return opt, validateRelease(0, opt.Reason)
}

// workerDrain tells a started worker that a drain began, and that its time is
// up. A nil workerDrain never drains.
type workerDrain struct {
	begin   sync.Once
	begun   chan struct{}
	expire  sync.Once
	expired chan struct{}
	reason  string
}

func newWorkerDrain() *workerDrain {
	return &workerDrain{begun: make(chan struct{}), expired: make(chan struct{})}
}

func (d *workerDrain) draining() bool {
	if d == nil {
		return false
	}
	select {
	case <-d.begun:
		return true
	default:
		return false
	}
}

// run drains the worker whose loop closes done as it ends.
func (d *workerDrain) run(opt DrainOptions, done <-chan struct{}) error {
	opt, err := opt.normalized()
	if err != nil {
		return err
	}
	d.begin.Do(func() {
		d.reason = opt.Reason
		close(d.begun)
	})
	timer := time.NewTimer(opt.Timeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		d.expire.Do(func() { close(d.expired) })
		<-done
	}
	return nil
}

type heldPhase uint8

const (
	heldWaiting heldPhase = iota
	heldRunning
	heldSettled
)

// heldJob is a claimed Flow. One side settles it, once: the worker when its
// handler returns, or a drain. The other side then leaves it alone.
type heldJob struct {
	record FlowRecord
	phase  heldPhase
	// state follows the lease of a workflow job, which a durable step renews.
	state *workflowContextState
}

func (j *heldJob) claim() ClaimedItem {
	record := j.record
	if j.state != nil {
		record = j.state.snapshot()
	}
	return claimedItem(record)
}

func claimedItem(job FlowRecord) ClaimedItem {
	return ClaimedItem{
		ID:           job.ID,
		PartitionKey: job.PartitionKey,
		LeaseToken:   job.LeaseToken,
		FencingToken: job.FencingToken,
	}
}

// heldBatch holds the jobs of one claim while their handlers run.
type heldBatch struct {
	drain    *workerDrain
	workflow bool
	// handle runs one handler and returns what settles its job.
	handle func(context.Context, *heldJob) func()
	// release hands claims back for a drain.
	release func([]ClaimedItem, ReleaseResult)

	mu      sync.Mutex
	jobs    []heldJob
	next    int
	settled sync.WaitGroup
}

func (b *heldBatch) hold(records []FlowRecord) {
	b.jobs = make([]heldJob, len(records))
	for index, record := range records {
		b.jobs[index].record = record
	}
	b.settled.Add(len(records))
}

// run returns once every job is settled. A handler that a drain gave up on
// may still be running then; nothing it returns is used.
func (b *heldBatch) run(ctx context.Context, concurrency int) {
	workers := max(1, min(concurrency, len(b.jobs)))
	if b.drain == nil {
		if workers == 1 {
			b.work(ctx)
			return
		}
	} else {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		done := make(chan struct{})
		defer close(done)
		go b.watch(done, cancel)
	}
	for range workers {
		go b.work(ctx)
	}
	b.settled.Wait()
}

func (b *heldBatch) work(ctx context.Context) {
	for job := b.start(); job != nil; job = b.start() {
		settle := b.handle(ctx, job)
		if b.finish(job) {
			settle()
			b.settled.Done()
		}
	}
}

// start picks the next job, unless none is left or the worker drains.
func (b *heldBatch) start() *heldJob {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.next == len(b.jobs) || b.drain.draining() {
		return nil
	}
	job := &b.jobs[b.next]
	b.next++
	job.phase = heldRunning
	if b.workflow {
		job.state = newWorkflowContextState(job.record)
	}
	return job
}

// finish reports whether the job is still the worker's to settle.
func (b *heldBatch) finish(job *heldJob) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if job.phase != heldRunning {
		return false
	}
	job.phase = heldSettled
	return true
}

// watch hands back what has not started as a drain begins, and what still
// runs when its time is up.
func (b *heldBatch) watch(done <-chan struct{}, cancel context.CancelFunc) {
	select {
	case <-done:
		return
	case <-b.drain.begun:
		b.handBack(heldWaiting)
	}
	select {
	case <-done:
	case <-b.drain.expired:
		cancel()
		b.handBack(heldRunning)
	}
}

func (b *heldBatch) handBack(phase heldPhase) {
	claims := b.take(phase)
	if len(claims) == 0 {
		return
	}
	b.release(claims, ReleaseResult{Reason: b.drain.reason})
	b.settled.Add(-len(claims))
}

func (b *heldBatch) take(phase heldPhase) []ClaimedItem {
	b.mu.Lock()
	defer b.mu.Unlock()
	var claims []ClaimedItem
	for index := range b.jobs {
		if job := &b.jobs[index]; job.phase == phase {
			job.phase = heldSettled
			claims = append(claims, job.claim())
		}
	}
	return claims
}
