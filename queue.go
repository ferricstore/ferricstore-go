package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

const queueCompletionBatchWindow = time.Millisecond

type QueueClient struct {
	client *Client
}

func NewQueueClient(client *Client) *QueueClient {
	return &QueueClient{client: client}
}

func (c *QueueClient) Queue(flowType string) *Queue {
	return &Queue{client: c.client, Type: flowType, State: "queued"}
}

type Queue struct {
	client *Client
	Type   string
	State  string
}

func (q *Queue) Enqueue(ctx context.Context, id string, payload any, opt CreateOptions) (*FlowRecord, error) {
	opt.ID = id
	opt.Type = q.Type
	opt.Payload = payload
	if opt.State == "" {
		opt.State = q.State
	}
	return q.client.Enqueue(ctx, opt)
}

func (q *Queue) EnqueueMany(ctx context.Context, items []CreateItem, opt CreateManyOptions) ([]FlowRecord, error) {
	opt.Items = items
	opt.Type = q.Type
	if opt.State == "" {
		opt.State = q.State
	}
	return q.client.EnqueueMany(ctx, opt)
}

func (q *Queue) InstallPolicy(ctx context.Context, opt PolicyOptions) (PolicySnapshot, error) {
	return q.client.SetPolicy(ctx, q.Type, opt)
}

func (c *QueueClient) InstallPolicy(ctx context.Context, flowType string, opt PolicyOptions) (PolicySnapshot, error) {
	return c.client.SetPolicy(ctx, flowType, opt)
}

func (q *Queue) Worker(worker string, handler QueueHandler, opts WorkerOptions) *QueueWorker {
	if opts.State == "" && len(opts.States) == 0 {
		opts.State = q.State
	}
	opts = snapshotWorkerOptions(opts)
	return &QueueWorker{client: q.client, Type: q.Type, Worker: worker, Handler: handler, Options: opts}
}

// QueueHandler handles one claimed Flow. Its error follows the ErrorPolicy,
// except that ReleaseWith hands the Flow back with no attempt spent.
type QueueHandler func(context.Context, FlowRecord) error

type ErrorPolicy int

const (
	ErrorPolicyRetry ErrorPolicy = iota
	ErrorPolicyFail
	ErrorPolicyReturn
)

type WorkerOptions struct {
	State          string
	States         []string
	PartitionKey   string
	PartitionKeys  []string
	BatchSize      int
	LeaseMS        int64
	NowMS          int64
	Concurrency    int
	ReclaimExpired *bool
	ReclaimRatio   *int64
	ClaimPayload   bool
	ErrorPolicy    ErrorPolicy
	// PreferPartitions are the partitions to take Flows from first, best
	// first; the others follow once those have none due (ferricstore2 0.2.12
	// or newer). At most 16, each one the worker claims from.
	PreferPartitions []string
	// PreferPartitionsFunc is asked before each claim, for a worker whose
	// preference changes. Use it or PreferPartitions.
	PreferPartitionsFunc func() []string
	// PreferWindowMS bounds the preference: no Flow is passed over for a
	// preferred one that fell due this many milliseconds or more after it. 0
	// means the server's default of 60,000.
	PreferWindowMS int64
}

func snapshotWorkerOptions(opts WorkerOptions) WorkerOptions {
	opts.States = append([]string(nil), opts.States...)
	opts.PartitionKeys = append([]string(nil), opts.PartitionKeys...)
	opts.PreferPartitions = append([]string(nil), opts.PreferPartitions...)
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

type QueueWorkerResult struct {
	Claimed    int
	Completed  int
	Retried    int
	Failed     int
	ClaimCalls int
	// Released counts the Flows handed back with no attempt spent.
	Released int
}

type QueueWorker struct {
	client  *Client
	Type    string
	Worker  string
	Handler QueueHandler
	Options WorkerOptions
}

// RunOnce claims one batch, runs its handlers and settles every Flow of it.
func (w *QueueWorker) RunOnce(ctx context.Context) (QueueWorkerResult, error) {
	return w.runOnce(ctx, nil)
}

func (w *QueueWorker) runOnce(ctx context.Context, drain *workerDrain) (QueueWorkerResult, error) {
	if w.Handler == nil {
		return QueueWorkerResult{}, errors.New("queue worker handler is nil")
	}
	opts := w.Options
	if err := validateWorkerOptions(opts); err != nil {
		return QueueWorkerResult{}, err
	}
	if opts.BatchSize == 0 {
		opts.BatchSize = 10
	}
	if opts.Concurrency == 0 {
		opts.Concurrency = 1
	}
	var payload *bool
	if opts.ClaimPayload {
		payload = Bool(true)
	}
	jobs, err := w.client.ClaimDue(ctx, ClaimDueOptions{
		Type:             w.Type,
		State:            opts.State,
		States:           opts.States,
		Worker:           w.Worker,
		PartitionKey:     opts.PartitionKey,
		PartitionKeys:    opts.PartitionKeys,
		LeaseMS:          opts.LeaseMS,
		Limit:            opts.BatchSize,
		NowMS:            opts.NowMS,
		ReclaimExpired:   opts.ReclaimExpired,
		ReclaimRatio:     opts.ReclaimRatio,
		Payload:          payload,
		PreferPartitions: opts.claimPreference(),
		PreferWindowMS:   opts.PreferWindowMS,
	})
	if err != nil {
		return QueueWorkerResult{ClaimCalls: 1}, err
	}
	result := QueueWorkerResult{Claimed: len(jobs), ClaimCalls: 1}
	if len(jobs) == 0 {
		return result, nil
	}
	var mu sync.Mutex
	var firstErr error
	successfulJobs := make(chan ClaimedItem, len(jobs))
	recordErr := func(err error) {
		if err == nil {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if firstErr == nil || (isOnlyContextError(firstErr) && !isOnlyContextError(err)) {
			firstErr = err
		}
	}
	count := func(counter *int, by int, err error) {
		recordErr(err)
		mu.Lock()
		defer mu.Unlock()
		*counter += by
	}
	settle := func(job FlowRecord, handlerErr error) {
		if handlerErr == nil {
			successfulJobs <- claimedItem(job)
			return
		}
		if outcome, ok := releaseOutcome(handlerErr); ok {
			released, err := releaseClaims(ctx, w.client, []ClaimedItem{claimedItem(job)}, outcome)
			count(&result.Released, released, err)
			return
		}
		if opts.ErrorPolicy == ErrorPolicyReturn {
			recordErr(handlerErr)
			return
		}
		if opts.ErrorPolicy == ErrorPolicyFail {
			_, err := w.client.Fail(ctx, FailOptions{
				ID:           job.ID,
				LeaseToken:   job.LeaseToken,
				FencingToken: job.FencingToken,
				PartitionKey: job.PartitionKey,
				Error:        errorPayload(handlerErr),
			})
			if err != nil {
				recordErr(err)
				return
			}
			count(&result.Failed, 1, nil)
			return
		}
		_, err := w.client.Retry(ctx, RetryOptions{
			ID:           job.ID,
			LeaseToken:   job.LeaseToken,
			FencingToken: job.FencingToken,
			PartitionKey: job.PartitionKey,
			Error:        errorPayload(handlerErr),
		})
		if err != nil {
			recordErr(err)
			return
		}
		count(&result.Retried, 1, nil)
	}
	batch := &heldBatch{
		drain: drain,
		handle: func(ctx context.Context, job *heldJob) func() {
			handlerErr := invokeQueueHandler(w.Handler, ctx, job.record)
			return func() { settle(job.record, handlerErr) }
		},
		release: func(claims []ClaimedItem, outcome ReleaseResult) {
			released, err := releaseDrainClaims(ctx, w.client, claims, outcome)
			count(&result.Released, released, err)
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
			if err := w.completeSuccessfulJobs(ctx, completions); err != nil {
				completionErrors = append(completionErrors, err)
			} else {
				result.Completed += len(completions)
			}
		}
		if !open {
			break
		}
	}
	mu.Lock()
	workerErr := firstErr
	mu.Unlock()
	return result, errors.Join(workerErr, errors.Join(completionErrors...))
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

func (w *QueueWorker) completeSuccessfulJobs(ctx context.Context, jobs []ClaimedItem) error {
	if len(jobs) == 0 {
		return nil
	}
	if len(jobs) == 1 {
		job := jobs[0]
		_, err := w.client.Complete(ctx, CompleteOptions{
			ID:           job.ID,
			LeaseToken:   job.LeaseToken,
			FencingToken: job.FencingToken,
			PartitionKey: job.PartitionKey,
		})
		return err
	}
	_, err := w.client.CompleteMany(ctx, CompleteManyOptions{
		Items: jobs,
	})
	return err
}

func errorPayload(err error) map[string]string {
	return map[string]string{"message": err.Error(), "type": fmt.Sprintf("%T", err)}
}
