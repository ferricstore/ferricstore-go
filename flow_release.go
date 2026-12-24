package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	maxFlowReleaseReasonBytes  = 64
	maxFlowPolicyReleases      = int64(1_000_000)
	defaultDrainReleaseTimeout = 30 * time.Second
)

var drainReleaseTimeout = defaultDrainReleaseTimeout

type drainReleaseError struct {
	cause error
}

func (e *drainReleaseError) Error() string {
	return e.cause.Error()
}

func (e *drainReleaseError) Unwrap() error {
	return e.cause
}

// ReleaseOptions hands one claimed Flow back. ID and the two tokens of the
// claim are needed.
//
//	err := client.Release(ctx, ferricstore.ReleaseOptions{
//		ID: job.ID, LeaseToken: job.LeaseToken, FencingToken: job.FencingToken,
//		PartitionKey: job.PartitionKey,
//		Reason:       "account over its rate limit",
//		RunAtMS:      now.Add(time.Minute).UnixMilli(),
//	})
type ReleaseOptions struct {
	// ID is the name of the claimed Flow.
	ID string
	// LeaseToken is the token the claim gave.
	LeaseToken string
	// FencingToken is the number the claim gave together with the lease token.
	FencingToken int64
	// PartitionKey is the partition of the Flow, as the claim reported it.
	PartitionKey string
	// RunAtMS is when the Flow may be claimed again; zero means at once.
	RunAtMS int64
	// Reason is kept in the Flow's history: 1 to 64 bytes, or empty for none.
	Reason string
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
}

// ReleaseManyOptions hands several claimed Flows back.
//
//	released, err := client.ReleaseMany(ctx, ferricstore.ReleaseManyOptions{
//		Items:       jobs,
//		Reason:      "shutting down",
//		Independent: ferricstore.Bool(true),
//	})
type ReleaseManyOptions struct {
	// PartitionKey is the partition of every item; when empty each item needs its own.
	PartitionKey string
	// Items are the claimed Flows. An empty list sends nothing.
	Items []ClaimedItem
	// RunAtMS is when the Flows may be claimed again, in milliseconds since
	// 1970; zero means at once.
	RunAtMS int64
	// Reason is kept in the history of each Flow: 1 to 64 bytes, or empty for
	// none.
	Reason string
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// Independent releases each item on its own, so that one whose lease is
	// gone does not stop the others.
	Independent *bool
}

// ReleaseItemsError names the Flows that the server did not take back, while it
// took the others. [Client.ReleaseMany] returns it when Independent is true.
type ReleaseItemsError struct {
	// Failures are the refused Flows, in the order they were sent.
	Failures []ReleaseItemFailure
}

// ReleaseItemFailure is one Flow that the server did not take back.
type ReleaseItemFailure struct {
	// Item is the claimed Flow as it was sent.
	Item ClaimedItem
	// Message is the answer of the server, such as "ERR stale flow lease".
	Message string
}

// Error lists the refused Flows with the reason of each.
func (e *ReleaseItemsError) Error() string {
	if e == nil || len(e.Failures) == 0 {
		return "ferricstore releases were rejected"
	}
	messages := make([]string, 0, len(e.Failures))
	for _, failure := range e.Failures {
		messages = append(messages, failure.Item.ID+": "+failure.Message)
	}
	return fmt.Sprintf("ferricstore rejected %d releases (%s)", len(e.Failures), strings.Join(messages, "; "))
}

// ReleaseResult is a handler outcome that hands the Flow back with no attempt
// spent. It is an error too, so that a queue handler can return it.
type ReleaseResult struct {
	// Reason is kept in the Flow's history: 1 to 64 bytes, or empty for none.
	Reason string
	// RunAtMS is when the Flow may be claimed again; zero means at once.
	RunAtMS int64
}

func (ReleaseResult) kind() string { return "release" }

// Error describes the release, so that a [QueueHandler] can return it as its
// error.
func (r ReleaseResult) Error() string {
	if r.Reason == "" {
		return "ferricstore: handler released the Flow"
	}
	return "ferricstore: handler released the Flow: " + r.Reason
}

// ReleaseWith makes a handler hand its Flow back without counting an attempt.
// Return it when nothing is wrong with the work and only this worker cannot do
// it now. It works in a [QueueHandler], where it is the error, and in a
// [WorkflowHandler], where it is the outcome. reason goes into the history, 1
// to 64 bytes or empty.
//
//	mailer := queue.Worker("mailer-1", func(ctx context.Context, job ferricstore.FlowRecord) error {
//		err := sendEmail(ctx, job.Payload)
//		if errors.Is(err, os.ErrDeadlineExceeded) {
//			release := ferricstore.ReleaseWith("mail server is busy")
//			release.RunAtMS = time.Now().Add(time.Minute).UnixMilli()
//			return release
//		}
//		return err
//	}, ferricstore.WorkerOptions{})
func ReleaseWith(reason string) ReleaseResult {
	return ReleaseResult{Reason: reason}
}

// Release hands a claimed Flow back to its state without counting an attempt,
// so that another worker may claim it. Use it when this worker cannot do the
// work now, for example because it shuts down.
//
//	err := client.Release(ctx, ferricstore.ReleaseOptions{
//		ID: job.ID, LeaseToken: job.LeaseToken, FencingToken: job.FencingToken,
//		PartitionKey: job.PartitionKey,
//		Reason:       "shutting down",
//	})
//
// After as many releases as MaxReleases in the policy allows, 100 at first, a
// further one counts as a retry. Releasing needs ferricstore2 0.2.11 or newer;
// other servers answer with an unknown-command or "unsupported opcode" error.
func (c *Client) Release(ctx context.Context, opt ReleaseOptions) error {
	if err := validateClaimedMutation(opt.ID, opt.LeaseToken, opt.FencingToken, opt.NowMS); err != nil {
		return err
	}
	if err := validateRelease(opt.RunAtMS, opt.Reason); err != nil {
		return err
	}
	args := []any{"FLOW.RELEASE", opt.ID, opt.LeaseToken, "FENCING", opt.FencingToken, "NOW", valueOrNow(opt.NowMS)}
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	appendRelease(&args, opt.RunAtMS, opt.Reason)
	return c.typedStatus(ctx, args...)
}

// ReleaseMany hands claimed Flows back, as [Client.Release] does, and returns
// how many the server took. With Independent set, a [ReleaseItemsError] names
// the rest; without it, one stale lease refuses all Flows of its partition.
//
//	released, err := client.ReleaseMany(ctx, ferricstore.ReleaseManyOptions{
//		Items: jobs, Reason: "shutting down", Independent: ferricstore.Bool(true),
//	})
//	var refused *ferricstore.ReleaseItemsError
//	if errors.As(err, &refused) {
//		slog.Info("some leases had run out", "released", released, "lost", len(refused.Failures))
//	}
func (c *Client) ReleaseMany(ctx context.Context, opt ReleaseManyOptions) (int, error) {
	if len(opt.Items) == 0 {
		return 0, nil
	}
	if err := validateClaimedItems(opt.Items, boolDefault(opt.Independent, false)); err != nil {
		return 0, err
	}
	if err := validateFlowExactNonNegative("flow now milliseconds", opt.NowMS); err != nil {
		return 0, err
	}
	if err := validateRelease(opt.RunAtMS, opt.Reason); err != nil {
		return 0, err
	}
	if err := validateClaimedItemPartitions(opt.PartitionKey, opt.Items, "FLOW.RELEASE_MANY"); err != nil {
		return 0, err
	}
	args := []any{"FLOW.RELEASE_MANY", mixedPartition(opt.PartitionKey), "NOW", valueOrNow(opt.NowMS)}
	appendRelease(&args, opt.RunAtMS, opt.Reason)
	appendBoolPtr(&args, "INDEPENDENT", opt.Independent)
	appendClaimedItems(&args, opt.PartitionKey, opt.Items)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return 0, err
	}
	return releasedItems(value, opt.Items)
}

func appendRelease(args *[]any, runAtMS int64, reason string) {
	if runAtMS != 0 {
		appendOpt(args, "RUN_AT", runAtMS)
	}
	appendOpt(args, "REASON", reason)
}

func validateRelease(runAtMS int64, reason string) error {
	if err := validateFlowExactNonNegative("flow run_at milliseconds", runAtMS); err != nil {
		return err
	}
	if len(reason) > maxFlowReleaseReasonBytes {
		return fmt.Errorf("flow release reason must be at most %d bytes", maxFlowReleaseReasonBytes)
	}
	return nil
}

func validateMaxReleases(limit *int64) error {
	if limit != nil && (*limit < 0 || *limit > maxFlowPolicyReleases) {
		return fmt.Errorf("flow policy max_releases must be between 0 and %d", maxFlowPolicyReleases)
	}
	return nil
}

// releasedItems counts the acknowledged items of a FLOW.RELEASE_MANY reply.
func releasedItems(value any, items []ClaimedItem) (int, error) {
	replies, listed := value.([]any)
	if !listed {
		if count, counted := value.(nativeCompactOKCount); counted && int(count) != len(items) {
			return 0, fmt.Errorf("FLOW.RELEASE_MANY acknowledged %d releases, sent %d", count, len(items))
		}
		if !isOK(value) {
			return 0, fmt.Errorf("FLOW.RELEASE_MANY returned %T, want acknowledgements", value)
		}
		return len(items), nil
	}
	if len(replies) != len(items) {
		return 0, fmt.Errorf("FLOW.RELEASE_MANY returned %d replies, sent %d", len(replies), len(items))
	}
	var rejected ReleaseItemsError
	for index, reply := range replies {
		if isOK(reply) {
			continue
		}
		failure, ok := reply.([]any)
		if !ok || len(failure) != 2 || !strings.EqualFold(asString(failure[0]), "error") {
			return 0, fmt.Errorf("FLOW.RELEASE_MANY reply %d is neither an acknowledgement nor an error", index)
		}
		rejected.Failures = append(rejected.Failures, ReleaseItemFailure{Item: items[index], Message: asString(failure[1])})
	}
	if len(rejected.Failures) > 0 {
		return len(items) - len(rejected.Failures), &rejected
	}
	return len(items), nil
}

// releaseDrainClaims hands a worker's claims back for a drain. It detaches
// cancellation from ctx so drain releases can complete even if the worker's
// context ends, while bounding the RPC with an explicit timeout.
func releaseDrainClaims(ctx context.Context, client *Client, items []ClaimedItem, outcome ReleaseResult) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), drainReleaseTimeout)
	defer cancel()
	released, err := releaseClaims(releaseCtx, client, items, outcome)
	if err != nil {
		return released, &drainReleaseError{cause: err}
	}
	return released, nil
}

// releaseClaims hands a worker's claims back and counts those that were still
// its own. A lease that is gone needs nothing more.
func releaseClaims(ctx context.Context, client *Client, items []ClaimedItem, outcome ReleaseResult) (int, error) {
	if len(items) == 1 {
		item := items[0]
		err := client.Release(ctx, ReleaseOptions{
			ID: item.ID, LeaseToken: item.LeaseToken, FencingToken: item.FencingToken,
			PartitionKey: item.PartitionKey, RunAtMS: outcome.RunAtMS, Reason: outcome.Reason,
		})
		switch {
		case err == nil:
			return 1, nil
		case leaseGone(err.Error()):
			return 0, nil
		default:
			return 0, err
		}
	}
	released, err := client.ReleaseMany(ctx, ReleaseManyOptions{
		Items: items, RunAtMS: outcome.RunAtMS, Reason: outcome.Reason, Independent: Bool(true),
	})
	var rejected *ReleaseItemsError
	if !errors.As(err, &rejected) {
		return released, err
	}
	var kept ReleaseItemsError
	for _, failure := range rejected.Failures {
		if !leaseGone(failure.Message) {
			kept.Failures = append(kept.Failures, failure)
		}
	}
	if len(kept.Failures) > 0 {
		return released, &kept
	}
	return released, nil
}

func leaseGone(message string) bool {
	return strings.Contains(message, "stale flow lease") ||
		strings.Contains(message, "flow not found") ||
		strings.Contains(message, "flow wrong state")
}

// releaseOutcome finds a release in what a handler returned as its error.
func releaseOutcome(err error) (ReleaseResult, bool) {
	var release ReleaseResult
	if errors.As(err, &release) {
		return release, true
	}
	var pointer *ReleaseResult
	if errors.As(err, &pointer) && pointer != nil {
		return *pointer, true
	}
	return ReleaseResult{}, false
}
