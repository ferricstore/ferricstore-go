package ferricstore

import (
	"context"
	"sync"
	"time"
)

const (
	defaultLeaseMS = int64(30_000)
	// leaseRenewals is how often a lease is extended in its own length.
	leaseRenewals = 3
	// leaseRenewalsAtOnce bounds how many extensions of a batch are under way.
	leaseRenewalsAtOnce = 16
	// refusalsOfLostLease is how often the server refuses a lease before the
	// worker takes it for lost: asking again changes nothing.
	refusalsOfLostLease = 2
)

// heldLease is what the server said about the lease of a held job.
type heldLease struct {
	token    string
	refusals int
	refusal  error
}

func (l heldLease) lost(token string) bool {
	return l.refusals >= refusalsOfLostLease && l.token == token
}

// leaseMS returns how long the worker holds a Flow.
func (opts WorkerOptions) leaseMS() int64 {
	if opts.LeaseMS == 0 {
		return defaultLeaseMS
	}
	return opts.LeaseMS
}

// renewedLeaseMS returns the lease that heldBatch keeps up, or 0 for none.
func (opts WorkerOptions) renewedLeaseMS() int64 {
	if opts.LeaseRenewal != nil && !*opts.LeaseRenewal {
		return 0
	}
	return opts.leaseMS()
}

// keepLeases extends the leases of the jobs that are not settled yet, each third
// of their length, until stop is called. It costs nothing for a batch that is
// done before the first is due, and stop cancels and waits for any in-flight
// renewal before returning.
func (b *heldBatch) keepLeases(ctx context.Context) (stop func()) {
	if b.leaseMS <= 0 || b.extend == nil {
		return func() {}
	}
	lease := time.Duration(min(b.leaseMS, int64(24*time.Hour/time.Millisecond))) * time.Millisecond
	every := max(lease/leaseRenewals, time.Millisecond)
	renewCtx, cancelRenew := context.WithCancel(ctx)
	done := make(chan struct{})
	callbackDone := make(chan struct{})
	var (
		mu       sync.Mutex
		stopped  bool
		stopOnce sync.Once
	)
	timer := time.AfterFunc(every, func() {
		defer close(callbackDone)
		mu.Lock()
		if stopped {
			mu.Unlock()
			return
		}
		mu.Unlock()
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		for {
			b.extendLeases(renewCtx, lease, done)
			select {
			case <-done:
				return
			case <-renewCtx.Done():
				return
			case <-ticker.C:
			}
		}
	})
	return func() {
		stopOnce.Do(func() {
			mu.Lock()
			stopped = true
			fired := !timer.Stop()
			close(done)
			cancelRenew()
			mu.Unlock()
			if fired {
				<-callbackDone
			}
		})
	}
}

// extendLeases asks once for each job that is held. One that fails is asked for
// again at the next turn: the server decides who holds the Flow when the work
// is done.
func (b *heldBatch) extendLeases(ctx context.Context, lease time.Duration, done <-chan struct{}) {
	callCtx, cancel := context.WithTimeout(ctx, lease)
	defer cancel()
	slots := make(chan struct{}, leaseRenewalsAtOnce)
	var asked sync.WaitGroup
	defer asked.Wait()
	for index := range b.jobs {
		select {
		case <-done:
			return
		case <-callCtx.Done():
			return
		default:
		}
		select {
		case <-done:
			return
		case <-callCtx.Done():
			return
		case slots <- struct{}{}:
		}
		claim, held := b.leased(index)
		if !held {
			<-slots
			continue
		}
		asked.Add(1)
		go func() {
			defer func() {
				<-slots
				asked.Done()
			}()
			b.extended(index, claim, b.extend(callCtx, claim))
		}()
	}
}

// leased returns the claim of a job whose lease is worth extending.
func (b *heldBatch) leased(index int) (ClaimedItem, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	job := &b.jobs[index]
	if job.phase == heldSettled {
		return ClaimedItem{}, false
	}
	claim := job.claim()
	return claim, !job.lease.lost(claim.LeaseToken)
}

// extended notes the answer of the server to an extension.
func (b *heldBatch) extended(index int, claim ClaimedItem, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	job := &b.jobs[index]
	if job.phase == heldSettled {
		return
	}
	if err == nil || !leaseGone(err.Error()) {
		if err == nil {
			job.lease = heldLease{}
		}
		return
	}
	if job.lease.token != claim.LeaseToken {
		job.lease = heldLease{token: claim.LeaseToken}
	}
	job.lease.refusals++
	job.lease.refusal = err
}

// keepClaim extends the lease of a claim for a worker.
func (c *Client) keepClaim(leaseMS int64) func(context.Context, ClaimedItem) error {
	return func(ctx context.Context, claim ClaimedItem) error {
		_, err := c.ExtendLease(ctx, claim.ID, claim.LeaseToken, claim.FencingToken, leaseMS, claim.PartitionKey)
		return err
	}
}
