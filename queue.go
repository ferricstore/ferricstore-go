package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

const queueCompletionBatchWindow = time.Millisecond

// QueueClient makes [Queue] values for work that has one step: send this mail,
// resize this image, call this service. For work that passes through several
// states use a [WorkflowClient].
type QueueClient struct {
	client *Client
}

// NewQueueClient returns a [QueueClient] that uses client. It opens no
// connection of its own, so close client when you are done.
//
//	emails := ferricstore.NewQueueClient(client).Queue("email")
func NewQueueClient(client *Client) *QueueClient {
	return &QueueClient{client: client}
}

// Queue returns the queue of one type of Flow. A queue needs no setup on the
// server: it exists as soon as something is put into it.
//
//	emails := ferricstore.NewQueueClient(client).Queue("email")
//	_, err := emails.Enqueue(ctx, "welcome-7", "ann@example.com", ferricstore.CreateOptions{})
func (c *QueueClient) Queue(flowType string) *Queue {
	return &Queue{client: c.client, Type: flowType, State: "queued"}
}

// Queue is one kind of work: put jobs in with [Queue.Enqueue] and take them out
// with a [Queue.Worker]. Each job is a Flow, so it survives crashes, is retried
// when it fails, and keeps a history.
type Queue struct {
	client *Client
	// Type is the type of the Flows in this queue, such as "email".
	Type string
	// State is the state new Flows wait in and the worker takes them from:
	// "queued" unless you change it.
	State string
}

// Enqueue puts one job into the queue. The server has stored it when Enqueue
// returns.
//
// id names the job; choose one that comes from your data, such as the number of
// the order, so that the same job cannot be put in twice. An id that is taken
// gives "ERR flow already exists", or no error with Idempotent when the job is
// the same. payload is what the worker gets. opt adds the rest, such as a
// delay; its ID, Type and Payload are replaced.
//
//	// remind the customer tomorrow, if the basket is still full
//	tomorrow := time.Now().Add(24 * time.Hour).UnixMilli()
//	_, err := queue.Enqueue(ctx, "basket-81:reminder", map[string]any{"customer": 7},
//		ferricstore.CreateOptions{RunAtMS: tomorrow, Idempotent: ferricstore.Bool(true)})
//
// It returns nil and no error, unless opt.ReturnRecord asks for the new Flow.
func (q *Queue) Enqueue(ctx context.Context, id string, payload any, opt CreateOptions) (*FlowRecord, error) {
	opt.ID = id
	opt.Type = q.Type
	opt.Payload = payload
	if opt.State == "" {
		opt.State = q.State
	}
	return q.client.Enqueue(ctx, opt)
}

// EnqueueMany puts many jobs into the queue in one request, which costs far
// less than one request each. With a PartitionKey in opt it is all or nothing.
// opt.Items and opt.Type are replaced.
//
//	_, err := queue.EnqueueMany(ctx, []ferricstore.CreateItem{
//		{ID: "invoice-1:mail", Payload: "ann@example.com"},
//		{ID: "invoice-2:mail", Payload: "bob@example.com"},
//	}, ferricstore.CreateManyOptions{PartitionKey: "invoices-december"})
func (q *Queue) EnqueueMany(ctx context.Context, items []CreateItem, opt CreateManyOptions) ([]FlowRecord, error) {
	opt.Items = items
	opt.Type = q.Type
	if opt.State == "" {
		opt.State = q.State
	}
	return q.client.EnqueueMany(ctx, opt)
}

// InstallPolicy sets how the jobs of this queue are retried and how long they
// are kept. Do it once when you deploy, or each time the service starts. It is
// [Client.SetPolicy] for the type of the queue.
//
//	_, err := queue.InstallPolicy(ctx, ferricstore.PolicyOptions{
//		Retry: &ferricstore.RetryPolicy{MaxRetries: 8, BaseMS: 2_000, MaxMS: 600_000},
//	})
func (q *Queue) InstallPolicy(ctx context.Context, opt PolicyOptions) (PolicySnapshot, error) {
	return q.client.SetPolicy(ctx, q.Type, opt)
}

// InstallPolicy is [Queue.InstallPolicy] for the type you name.
//
//	queues := ferricstore.NewQueueClient(client)
//	_, err := queues.InstallPolicy(ctx, "email", ferricstore.PolicyOptions{
//		Retry: &ferricstore.RetryPolicy{MaxRetries: 8},
//	})
func (c *QueueClient) InstallPolicy(ctx context.Context, flowType string, opt PolicyOptions) (PolicySnapshot, error) {
	return c.client.SetPolicy(ctx, flowType, opt)
}

// Worker returns a worker that claims jobs of this queue and calls handler for
// each. worker is its name in the history and in logs; use the name of the host
// or the pod.
//
//	mailer := queue.Worker("mailer-1", func(ctx context.Context, job ferricstore.FlowRecord) error {
//		return sendEmail(ctx, job.Payload)
//	}, ferricstore.WorkerOptions{Concurrency: 10})
//	_, err := mailer.RunForever(ctx, time.Second)
//
// A handler that returns nil completes the job, and an error has it tried again
// as the policy says. Nothing runs until you call [QueueWorker.RunForever],
// [QueueWorker.Start] or [QueueWorker.RunOnce]. A job can be handled twice when
// a worker dies halfway, so give other systems an idempotency key made from
// job.ID.
func (q *Queue) Worker(worker string, handler QueueHandler, opts WorkerOptions) *QueueWorker {
	if opts.State == "" && len(opts.States) == 0 {
		opts.State = q.State
	}
	opts = snapshotWorkerOptions(opts)
	if opts.WorkerPool != nil && opts.WorkerPool.Worker == "" {
		opts.WorkerPool.Worker = resolveWorkerPoolMemberName("", worker)
	}
	return &QueueWorker{client: q.client, Type: q.Type, Worker: worker, Handler: handler, Options: opts}
}

// QueueHandler does the work of one claimed Flow. Return nil when it is done:
// the worker then completes the Flow. An error follows the [ErrorPolicy] of the
// worker, which tries again unless you say otherwise, and [ReleaseWith] hands
// the Flow back without counting an attempt. A panic counts as an error, a
// [HandlerPanicError].
//
//	var handler ferricstore.QueueHandler = func(ctx context.Context, job ferricstore.FlowRecord) error {
//		address, _ := job.Payload.([]byte)
//		return sendEmail(ctx, string(address))
//	}
//
// ctx is cancelled when the worker is stopped, so pass it on.
type QueueHandler func(context.Context, FlowRecord) error

// ErrorPolicy says what a worker does with a Flow whose handler returned an
// error.
type ErrorPolicy int

// What a worker can do when a handler returns an error.
const (
	// ErrorPolicyRetry tries the Flow again later, as the policy of its type
	// says. It is the default.
	ErrorPolicyRetry ErrorPolicy = iota
	// ErrorPolicyFail ends the Flow as failed at the first error. Use it for
	// work that must not run twice.
	ErrorPolicyFail
	// ErrorPolicyReturn stops the worker with the error and leaves the Flow as
	// it is, held until its lease runs out. Use it in tests, or to settle Flows
	// yourself.
	ErrorPolicyReturn
)

// WorkerOptions says what a worker claims and how it runs. An empty value
// claims ten Flows at a time, of those created without a partition key, and
// handles them one after the other.
//
//	options := ferricstore.WorkerOptions{
//		BatchSize:   20,
//		Concurrency: 20,
//		LeaseMS:     120_000, // a video takes up to two minutes
//	}
//
// While it works, the worker extends the leases of all Flows it holds, so the
// work may take longer than LeaseMS. Flows that wait for a free handler are held
// too: for work that takes minutes keep BatchSize no larger than Concurrency, so
// that other workers can take them.
type WorkerOptions struct {
	// State is the state to claim from; empty means the State of the [Queue]. A
	// workflow worker takes its states from [Workflow.Worker] instead.
	State string
	// States are several states to claim from, each once. Use it or State.
	States []string
	// PartitionKey claims only Flows of this partition. Empty claims Flows that
	// were created without one, and "ANY" claims all.
	PartitionKey string
	// PartitionKeys claims from several partitions, each once. Use it or
	// PartitionKey.
	PartitionKeys []string
	// BatchSize is the most Flows to claim at a time; 0 means 10.
	BatchSize int
	// LeaseMS is how long a Flow stays with a worker that has died, in
	// milliseconds; 0 means 30,000. A living worker extends the leases each
	// third of this time.
	LeaseMS int64
	// LeaseRenewal set to false lets the leases run out while handlers work, so
	// that another worker takes a Flow that is not finished after LeaseMS. nil
	// means true.
	LeaseRenewal *bool
	// NowMS replaces the client's clock, for tests. Leave it 0 in a service:
	// the worker would claim as of that one moment for ever. ferricstore2
	// ignores it.
	NowMS int64
	// Concurrency is how many handlers run at once; 0 means 1.
	Concurrency int
	// ReclaimExpired says whether to take Flows whose lease ran out, such as
	// those of a crashed worker. nil means true.
	ReclaimExpired *bool
	// ReclaimRatio is the share of a batch, in percent, that goes to such Flows
	// first; nil means 25.
	ReclaimRatio *int64
	// ClaimPayload asks for the payload with the claim. A worker gets it either
	// way, so you need not set this.
	ClaimPayload bool
	// ClaimValues are the names of the named values to get with each Flow, for
	// [WorkflowContext.Value] and the Values of the job. A Flow without one of
	// them is claimed all the same.
	ClaimValues []string
	// ErrorPolicy says what happens when a handler returns an error; the
	// default tries again.
	ErrorPolicy ErrorPolicy
	// Logger is told what the worker could cope with by itself: a Flow that
	// another worker took over, a server that was gone for a while. nil means
	// [slog.Default].
	Logger *slog.Logger
	// PreferPartitions are the partitions to take Flows from first, the best
	// first, for example those whose data this machine has in memory. The
	// others follow once these have none due. At most 16, each one the worker
	// claims from. Needs ferricstore2 0.2.12 or newer.
	PreferPartitions []string
	// PreferPartitionsFunc is asked before each claim, for a worker whose
	// preference changes. Use it or PreferPartitions.
	PreferPartitionsFunc func() []string
	// PreferStates are the states to take Flows from first, the best first;
	// the others follow once these have none due (ferricstore2 0.2.18 or
	// newer). Up to 16 unique non-empty states, excluding "running" and "any".
	PreferStates []string
	// PreferStatesFunc is asked before each claim, for a worker whose
	// preferred states change. Use it or PreferStates.
	PreferStatesFunc func() []string
	// PreferWindowMS bounds PreferPartitions and PreferStates: a Flow that has
	// been due this many milliseconds longer than a preferred one goes first
	// after all. 0 means 60,000.
	PreferWindowMS int64
	// WorkerPool opts this worker into server-assigned partition preference
	// via FLOW.WORKER_HEARTBEAT (ferricstore2 0.2.18 or newer). Leave nil to
	// keep heartbeat commands off. Cannot be combined with PreferPartitions or
	// PreferPartitionsFunc.
	WorkerPool *WorkerPoolOptions
	// OnLoginExpiring is called once when a self-renewing temporary login
	// reaches its MAX ceiling or is revoked or expired and the worker begins
	// draining its held Flows. Leave nil if you do not need a notification; the
	// worker still drains cleanly on its own.
	//
	//	options := ferricstore.WorkerOptions{
	//		OnLoginExpiring: func(event ferricstore.LoginExpiringEvent) {
	//			slog.Info("worker login expiring", "username", event.Username, "reason", event.Reason)
	//		},
	//	}
	//	_ = options
	OnLoginExpiring func(LoginExpiringEvent)
}

func snapshotWorkerOptions(opts WorkerOptions) WorkerOptions {
	opts.States = append([]string(nil), opts.States...)
	opts.PartitionKeys = append([]string(nil), opts.PartitionKeys...)
	opts.PreferPartitions = append([]string(nil), opts.PreferPartitions...)
	opts.PreferStates = append([]string(nil), opts.PreferStates...)
	opts.ClaimValues = append([]string(nil), opts.ClaimValues...)
	opts.WorkerPool = snapshotWorkerPoolOptions(opts.WorkerPool)
	if opts.LeaseRenewal != nil {
		value := *opts.LeaseRenewal
		opts.LeaseRenewal = &value
	}
	if opts.ReclaimExpired != nil {
		value := *opts.ReclaimExpired
		opts.ReclaimExpired = &value
	}
	if opts.ReclaimRatio != nil {
		value := *opts.ReclaimRatio
		opts.ReclaimRatio = &value
	}
	return opts
}

// QueueWorkerResult counts what a worker did.
type QueueWorkerResult struct {
	// Claimed is how many Flows it took.
	Claimed int
	// Completed is how many it finished.
	Completed int
	// Retried is how many will be tried again after an error.
	Retried int
	// Failed is how many it ended as failed, with [ErrorPolicyFail]. A Flow
	// that fails because its retries are used up counts as Retried.
	Failed int
	// ClaimCalls is how many times it asked for work.
	ClaimCalls int
	// Released is how many it handed back without counting an attempt.
	Released int
	// Lost is how many were no longer its own when it was done with them, as
	// another worker had taken them over or somebody had cancelled them. Their
	// work may be done twice.
	Lost int
}

// QueueWorker claims Flows of one type and runs a handler for each. Make one
// with [Queue.Worker], and run as many as you like, in one process or on many
// machines: the server gives each Flow to one of them.
type QueueWorker struct {
	client *Client
	// Type is the type of the Flows it claims.
	Type string
	// Worker is its name, for the history and logs.
	Worker string
	// Handler does the work of each claimed Flow.
	Handler QueueHandler
	// Options says what it claims and how it runs.
	Options WorkerOptions
}

// RunOnce claims one batch, handles it and returns when every Flow of it is
// settled. With nothing due it returns at once, with Claimed 0. Use it in
// tests, or in a job that something else starts.
//
//	done, err := worker.RunOnce(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Println(done.Completed, "done,", done.Retried, "to try again")
//
// The error is a claim or a settlement that the server refused, not the error of
// a handler: that is kept with the Flow. It comes after all Flows of the batch
// had their turn. A Flow that another worker took over is no error, but counted
// as Lost.
func (w *QueueWorker) RunOnce(ctx context.Context) (QueueWorkerResult, error) {
	result, done := w.runOnce(ctx, nil, nil, nil)
	return result, done.err
}

func (w *QueueWorker) runOnce(ctx context.Context, drain *workerDrain, login *workerLoginKeeper, pool *workerPoolKeeper) (QueueWorkerResult, turn) {
	if w.Handler == nil {
		return QueueWorkerResult{}, turn{err: errors.New("queue worker handler is nil")}
	}
	opts, err := w.Options.withDefaults()
	if err != nil {
		return QueueWorkerResult{}, turn{err: err}
	}
	claim := opts.claim(w.Type, w.Worker)
	claim.State, claim.States = opts.State, opts.States
	if pool != nil || opts.WorkerPool != nil {
		preferPartitions, err := opts.resolveWorkerPreferPartitions(ctx, w.client, w.Worker, pool, len(claim.PreferStates))
		if err != nil {
			return QueueWorkerResult{}, turn{err: err}
		}
		claim.PreferPartitions = preferPartitions
	}
	jobs, calls, err := claimWithinLimit(ctx, w.client, claim)
	result := QueueWorkerResult{Claimed: len(jobs), ClaimCalls: calls}
	if err != nil || len(jobs) == 0 {
		return result, turn{err: err}
	}
	login.observeClaimedFlows(jobs, opts.leaseMS())
	var settled settlement
	var mu sync.Mutex
	successfulJobs := make(chan ClaimedItem, len(jobs))
	count := func(counter *int, err error) {
		if err != nil {
			settled.refused(err)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		*counter++
	}
	settle := func(job FlowRecord, handlerErr error) {
		outcome, release := releaseOutcome(handlerErr)
		switch {
		case handlerErr == nil:
			successfulJobs <- claimedItem(job)
		case release:
			settled.gaveBack(releaseClaims(ctx, w.client, []ClaimedItem{claimedItem(job)}, outcome))
		case opts.ErrorPolicy == ErrorPolicyReturn:
			settled.handlerFailed(handlerErr)
		case opts.ErrorPolicy == ErrorPolicyFail:
			count(&result.Failed, w.client.failHeld(ctx, claimedItem(job), handlerErr))
		default:
			count(&result.Retried, w.client.retryHeld(ctx, claimedItem(job), handlerErr))
		}
	}
	batch := &heldBatch{
		drain:   drain,
		leaseMS: opts.renewedLeaseMS(),
		extend:  w.client.keepClaim(opts.leaseMS()),
		onLost:  settled.refused,
		handle: func(ctx context.Context, job *heldJob) func() {
			handlerErr := invokeQueueHandler(w.Handler, ctx, job.record)
			return func() { settle(job.record, handlerErr) }
		},
		release: func(claims []ClaimedItem, outcome ReleaseResult) {
			settled.gaveBack(releaseDrainClaims(ctx, w.client, claims, outcome))
		},
	}
	batch.hold(jobs)
	go func() {
		batch.run(ctx, opts.Concurrency)
		close(successfulJobs)
	}()
	var completionErrors []error
	for {
		completions, open := nextQueueCompletionBatch(successfulJobs, opts.BatchSize)
		if len(completions) > 0 {
			completed, err := w.completeSuccessfulJobs(ctx, completions, &settled)
			result.Completed += completed
			if err != nil {
				completionErrors = append(completionErrors, err)
			}
		}
		if !open {
			break
		}
	}
	done := turn{claimed: len(jobs)}
	result.Lost, result.Released, done.err, done.final = settled.outcome(opts.Logger, w.Worker)
	if len(completionErrors) > 0 {
		done.err = errors.Join(append([]error{done.err}, completionErrors...)...)
	}
	return result, done
}

// withDefaults checks the options and fills in those that were left out.
func (opts WorkerOptions) withDefaults() (WorkerOptions, error) {
	if err := validateWorkerOptions(opts); err != nil {
		return opts, err
	}
	if opts.BatchSize == 0 {
		opts.BatchSize = 10
	}
	if opts.Concurrency == 0 {
		opts.Concurrency = 1
	}
	return opts, nil
}

// claim returns the claim of a worker with these options, without its states.
func (opts WorkerOptions) claim(flowType, worker string) ClaimDueOptions {
	var payload *bool
	if opts.ClaimPayload {
		payload = Bool(true)
	}
	return ClaimDueOptions{
		Type:             flowType,
		Worker:           worker,
		PartitionKey:     opts.PartitionKey,
		PartitionKeys:    opts.PartitionKeys,
		LeaseMS:          opts.LeaseMS,
		Limit:            opts.BatchSize,
		NowMS:            opts.NowMS,
		ReclaimExpired:   opts.ReclaimExpired,
		ReclaimRatio:     opts.ReclaimRatio,
		Payload:          payload,
		Values:           opts.ClaimValues,
		PreferPartitions: opts.claimPreference(),
		PreferStates:     opts.claimPreferStates(),
		PreferWindowMS:   opts.PreferWindowMS,
	}
}

func (opts WorkerOptions) resolveWorkerPreferPartitions(
	ctx context.Context,
	client *Client,
	worker string,
	pool *workerPoolKeeper,
	preferStatesCount int,
) ([]string, error) {
	if pool != nil {
		return pool.preferredPartitions(preferStatesCount), nil
	}
	return heartbeatOnceForRunOnce(ctx, client, worker, *opts.WorkerPool, preferStatesCount)
}

func validateWorkerOptions(opts WorkerOptions) error {
	if opts.BatchSize < 0 {
		return errors.New("queue worker batch size must be non-negative")
	}
	if opts.Concurrency < 0 {
		return errors.New("queue worker concurrency must be non-negative")
	}
	if opts.LeaseMS < 0 {
		return errors.New("queue worker lease must be non-negative")
	}
	if opts.ErrorPolicy < ErrorPolicyRetry || opts.ErrorPolicy > ErrorPolicyReturn {
		return fmt.Errorf("queue worker error policy %d is invalid", opts.ErrorPolicy)
	}
	if err := validateWorkerPreference(opts); err != nil {
		return err
	}
	if duplicate, ok := firstDuplicateString(opts.States); ok {
		return fmt.Errorf("queue worker state %q is duplicated", duplicate)
	}
	if duplicate, ok := firstDuplicateString(opts.PartitionKeys); ok {
		return fmt.Errorf("queue worker partition key %q is duplicated", duplicate)
	}
	return nil
}

func firstDuplicateString(values []string) (string, bool) {
	const linearScanLimit = 16
	if len(values) > linearScanLimit {
		seen := make(map[string]struct{}, len(values))
		for _, value := range values {
			if _, exists := seen[value]; exists {
				return value, true
			}
			seen[value] = struct{}{}
		}
		return "", false
	}
	for index, value := range values {
		for previous := 0; previous < index; previous++ {
			if values[previous] == value {
				return value, true
			}
		}
	}
	return "", false
}

func nextQueueCompletionBatch(successes <-chan ClaimedItem, maxSize int) ([]ClaimedItem, bool) {
	first, open := <-successes
	if !open {
		return nil, false
	}
	capacity := 1
	if maxSize > 1 {
		capacity = min(maxSize, max(1, cap(successes)))
	}
	batch := make([]ClaimedItem, 1, capacity)
	batch[0] = first
	if maxSize <= 1 {
		return batch, true
	}
	timer := time.NewTimer(queueCompletionBatchWindow)
	defer timer.Stop()
	for len(batch) < maxSize {
		select {
		case job, open := <-successes:
			if !open {
				return batch, false
			}
			batch = append(batch, job)
		case <-timer.C:
			return batch, true
		}
	}
	return batch, true
}

// completeSuccessfulJobs completes jobs whose handler returned nil and returns
// how many the server took. Those that are no longer the worker's are counted in
// settled, and any other refusal is returned.
func (w *QueueWorker) completeSuccessfulJobs(ctx context.Context, jobs []ClaimedItem, settled *settlement) (int, error) {
	if len(jobs) == 1 {
		job := jobs[0]
		_, err := w.client.Complete(ctx, CompleteOptions{
			ID:           job.ID,
			LeaseToken:   job.LeaseToken,
			FencingToken: job.FencingToken,
			PartitionKey: job.PartitionKey,
		})
		switch {
		case err == nil:
			return 1, nil
		case leaseGone(err.Error()):
			settled.refused(err)
			return 0, nil
		default:
			return 0, err
		}
	}
	_, err := w.client.CompleteMany(ctx, CompleteManyOptions{Items: jobs, Independent: Bool(true)})
	if err == nil {
		return len(jobs), nil
	}
	var refused *CompleteItemsError
	if !errors.As(err, &refused) {
		return 0, err
	}
	var kept []CompleteItemFailure
	for _, failure := range refused.Failures {
		if leaseGone(failure.Message) {
			settled.refused(errors.New(failure.Message))
		} else {
			kept = append(kept, failure)
		}
	}
	completed := len(jobs) - len(refused.Failures)
	if len(kept) == 0 {
		return completed, nil
	}
	return completed, &CompleteItemsError{Failures: kept}
}

// failHeld ends a Flow that a worker holds as failed, and keeps the error.
func (c *Client) failHeld(ctx context.Context, job ClaimedItem, reason error) error {
	return withStorableError(ctx, reason, func(ctx context.Context, payload any) error {
		_, err := c.Fail(ctx, FailOptions{
			ID:           job.ID,
			LeaseToken:   job.LeaseToken,
			FencingToken: job.FencingToken,
			PartitionKey: job.PartitionKey,
			Error:        payload,
		})
		return err
	})
}

// retryHeld has a Flow that a worker holds tried again, and keeps the error.
func (c *Client) retryHeld(ctx context.Context, job ClaimedItem, reason error) error {
	return withStorableError(ctx, reason, func(ctx context.Context, payload any) error {
		_, err := c.Retry(ctx, RetryOptions{
			ID:           job.ID,
			LeaseToken:   job.LeaseToken,
			FencingToken: job.FencingToken,
			PartitionKey: job.PartitionKey,
			Error:        payload,
		})
		return err
	})
}

func errorPayload(err error) map[string]string {
	return map[string]string{"message": err.Error(), "type": fmt.Sprintf("%T", err)}
}
