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

// DrainOptions says how long a draining worker waits for its handlers. See
// [QueueWorkerHandle.Drain].
//
//	// Kubernetes kills the pod 30 seconds after SIGTERM
//	options := ferricstore.DrainOptions{Timeout: 20 * time.Second, Reason: "deploy"}
type DrainOptions struct {
	// Timeout is how long running handlers may take to finish; 0 means 25
	// seconds. Keep it shorter than what your platform allows before it kills
	// the process.
	Timeout time.Duration
	// Reason is kept in the history of each Flow that is handed back, at most
	// 64 bytes; empty means "drain".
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

// beginning is closed when a drain begins.
func (d *workerDrain) beginning() <-chan struct{} {
	if d == nil {
		return nil
	}
	return d.begun
}

// beginGraceful stops new claims and hands back waiting Flows while allowing
// running handlers to finish cleanly.
func (d *workerDrain) beginGraceful(reason string) {
	if d == nil {
		return
	}
	d.begin.Do(func() {
		if reason == "" {
			reason = "drain"
		}
		d.reason = reason
		close(d.begun)
	})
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
	lease  heldLease
	// state follows the lease of a workflow job, which a durable step renews.
	state *workflowContextState
	// takenClaim is the claim take() handed back during drain when takenByDrain is true.
	takenClaim   ClaimedItem
	takenByDrain bool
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
	// stepLeaseMS is how long a durable step of a workflow handler holds the
	// Flow.
	stepLeaseMS int64
	// handle runs one handler and returns what settles its job.
	handle func(context.Context, *heldJob) func()
	// release hands claims back for a drain.
	release func([]ClaimedItem, ReleaseResult)
	// releaseAdopted issues a best-effort release for a refreshed workflow
	// lease adopted after take() already read an older claim.
	releaseAdopted func(ClaimedItem, ReleaseResult)
	// onErr records drain-time errors (such as ErrDurableMutationUncertain).
	onErr func(error)
	// leaseMS is the length of the leases to keep up with extend while their
	// jobs are held; 0 lets them run out.
	leaseMS int64
	extend  func(context.Context, ClaimedItem) error
	// onLost is told about a job that another worker took before its handler
	// started.
	onLost func(error)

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
	if b.drain != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		done := make(chan struct{})
		defer close(done)
		go b.watch(done, cancel)
	}
	defer b.keepLeases(ctx)()
	if b.drain == nil && workers == 1 {
		b.work(ctx)
		return
	}
	for range workers {
		go b.work(ctx)
	}
	b.settled.Wait()
}

func (b *heldBatch) work(ctx context.Context) {
	for job := b.start(); job != nil; job = b.start() {
		settle := b.handle(ctx, job)
		owned, adopted, releaseAdopted := b.finish(job)
		if owned {
			settle()
			b.settled.Done()
		} else if releaseAdopted && b.releaseAdopted != nil {
			b.releaseAdopted(adopted, ReleaseResult{Reason: b.drain.reason})
		}
	}
}

// start picks the next job, unless none is left or the worker drains. It passes
// over a job that another worker has by now.
func (b *heldBatch) start() *heldJob {
	b.mu.Lock()
	defer b.mu.Unlock()
	for b.next < len(b.jobs) && !b.drain.draining() {
		job := &b.jobs[b.next]
		b.next++
		if job.lease.lost(job.record.LeaseToken) {
			job.phase = heldSettled
			if b.onLost != nil {
				b.onLost(job.lease.refusal)
			}
			b.settled.Done()
			continue
		}
		job.phase = heldRunning
		if b.workflow {
			job.state = newWorkflowContextState(job.record)
			job.state.leaseMS = b.stepLeaseMS
		}
		return job
	}
	return nil
}

// finish reports whether the job is still the worker's to settle. When a drain
// already took a workflow job before a durable step adopted a refreshed claim,
// finish returns that claim for a best-effort release so rotated leases are
// not leaked.
func (b *heldBatch) finish(job *heldJob) (owned bool, adopted ClaimedItem, releaseAdopted bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if job.phase == heldRunning {
		job.phase = heldSettled
		return true, ClaimedItem{}, false
	}
	if job.state == nil || !job.takenByDrain {
		return false, ClaimedItem{}, false
	}
	record, uncertain := job.state.snapshotWithUncertainty()
	if uncertain != nil {
		return false, ClaimedItem{}, false
	}
	current := claimedItem(record)
	if current.FencingToken > job.takenClaim.FencingToken ||
		(current.LeaseToken != "" && current.LeaseToken != job.takenClaim.LeaseToken) {
		return false, current, true
	}
	return false, ClaimedItem{}, false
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
		claims, errs, taken := b.take(heldRunning)
		cancel()
		b.finishHandBack(claims, errs, taken)
	}
}

func (b *heldBatch) handBack(phase heldPhase) {
	claims, errs, taken := b.take(phase)
	b.finishHandBack(claims, errs, taken)
}

func (b *heldBatch) finishHandBack(claims []ClaimedItem, errs []error, taken int) {
	if taken == 0 {
		return
	}
	if b.onErr != nil {
		for _, err := range errs {
			b.onErr(err)
		}
	}
	if len(claims) > 0 {
		b.release(claims, ReleaseResult{Reason: b.drain.reason})
	}
	b.settled.Add(-taken)
}

func (b *heldBatch) take(phase heldPhase) ([]ClaimedItem, []error, int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var claims []ClaimedItem
	var errs []error
	taken := 0
	for index := range b.jobs {
		job := &b.jobs[index]
		if job.phase != phase {
			continue
		}
		job.phase = heldSettled
		taken++
		if job.state != nil {
			record, uncertain := job.state.snapshotWithUncertainty()
			if uncertain != nil {
				errs = append(errs, uncertain)
				continue
			}
			claim := claimedItem(record)
			job.takenClaim = claim
			job.takenByDrain = true
			claims = append(claims, claim)
			continue
		}
		claim := claimedItem(job.record)
		job.takenClaim = claim
		job.takenByDrain = true
		claims = append(claims, claim)
	}
	return claims, errs, taken
}
