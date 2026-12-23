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

// ReleaseOptions hands one leased Flow back.
type ReleaseOptions struct {
	ID           string
	LeaseToken   string
	FencingToken int64
	PartitionKey string
	// RunAtMS is when the Flow may be claimed again; zero means at once.
	RunAtMS int64
	// Reason is kept in the Flow's history: 1 to 64 bytes, or empty for none.
	Reason string
	NowMS  int64
}

// ReleaseManyOptions hands several leased Flows back.
type ReleaseManyOptions struct {
	// PartitionKey is the partition of every item; when empty each item needs its own.
	PartitionKey string
	Items        []ClaimedItem
	RunAtMS      int64
	Reason       string
	NowMS        int64
	// Independent releases each item on its own, so that one whose lease is
	// gone does not stop the others.
	Independent *bool
}

// ReleaseItemsError names the releases a server rejected while it applied the others.
type ReleaseItemsError struct {
	Failures []ReleaseItemFailure
}

// ReleaseItemFailure is one rejected release.
type ReleaseItemFailure struct {
	Item    ClaimedItem
	Message string
}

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

func (r ReleaseResult) Error() string {
	if r.Reason == "" {
		return "ferricstore: handler released the Flow"
	}
	return "ferricstore: handler released the Flow: " + r.Reason
}

// ReleaseWith hands the Flow back, from a queue or a workflow handler.
func ReleaseWith(reason string) ReleaseResult {
	return ReleaseResult{Reason: reason}
}

// Release hands a leased Flow back to its state with no attempt spent, so that
// another worker may claim it. The server keeps count: past the policy's
// MaxReleases it applies a release as a retry. It needs ferricstore2 0.2.11 or
// newer; other servers answer with an unknown-command error.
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

// ReleaseMany hands leased Flows back, as Release does, and returns how many
// the server took. With Independent set, a *ReleaseItemsError names the rest.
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
