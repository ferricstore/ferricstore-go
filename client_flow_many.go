package ferricstore

import (
	"context"
)

// CompleteMany finishes a batch of claimed Flows in one request. All get the
// same Result; for a result of their own, call [Client.Complete] for each. It
// returns nil and no error when all were completed.
//
//	jobs, err := client.ClaimJobs(ctx, ferricstore.ClaimDueOptions{
//		Type: "email", Worker: "mailer-1", Limit: 100,
//	})
//	if err != nil {
//		return err
//	}
//	// Send the e-mails here, then:
//	_, err = client.CompleteMany(ctx, ferricstore.CompleteManyOptions{Items: jobs, Result: "sent"})
//
// Without Independent, one lease that ran out refuses every Flow of its
// partition: none of them is completed. With Independent the others are, and a
// [CompleteItemsError] names the refused ones:
//
//	_, err := client.CompleteMany(ctx, ferricstore.CompleteManyOptions{
//		Items: jobs, Independent: ferricstore.Bool(true),
//	})
//	var refused *ferricstore.CompleteItemsError
//	if errors.As(err, &refused) {
//		slog.Warn("other workers took over some jobs", "jobs", len(refused.Failures))
//	}
//
// An empty list of items does nothing.
func (c *Client) CompleteMany(ctx context.Context, opt CompleteManyOptions) ([]FlowRecord, error) {
	if len(opt.Items) == 0 {
		return nil, nil
	}
	if err := validateCompleteManyOptions(opt); err != nil {
		return nil, err
	}
	if err := validateClaimedItemPartitions(opt.PartitionKey, opt.Items, "FLOW.COMPLETE_MANY"); err != nil {
		return nil, err
	}
	now := valueOrNow(opt.NowMS)
	if records, ok, err := c.tryCompleteManyNativeCompact(ctx, opt, now); ok || err != nil {
		return records, err
	}
	args := []any{"FLOW.COMPLETE_MANY", mixedPartition(opt.PartitionKey)}
	if err := c.appendEncoded(&args, "RESULT", opt.Result); err != nil {
		return nil, err
	}
	if err := c.appendEncoded(&args, "PAYLOAD", opt.Payload); err != nil {
		return nil, err
	}
	appendInt64Ptr(&args, "TTL", opt.TTLMS)
	appendOpt(&args, "NOW", now)
	appendBoolPtr(&args, "INDEPENDENT", opt.Independent)
	if err := c.appendNamedValues(&args, opt.NamedValues); err != nil {
		return nil, err
	}
	appendAttributes(&args, nil, opt.AttributesMerge, opt.AttributesDelete)
	appendStateMeta(&args, opt.StateMeta)
	appendClaimedItems(&args, opt.PartitionKey, opt.Items)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	records, err := recordsOrNil(value, c.codec, len(opt.Items))
	return records, completedItemRefusals(opt.Items, err)
}

// TransitionMany moves a batch of claimed Flows to another state in one
// request, where the next workers take them. It returns nil and no error when
// all were moved. One stale lease refuses every Flow of its partition.
//
//	packed := make([]ferricstore.FencedItem, 0, len(jobs))
//	for _, job := range jobs {
//		packed = append(packed, ferricstore.FencedItem{
//			ID: job.ID, LeaseToken: job.LeaseToken, FencingToken: job.FencingToken,
//			PartitionKey: job.PartitionKey,
//		})
//	}
//	_, err := client.TransitionMany(ctx, ferricstore.TransitionManyOptions{
//		FromState: "running", ToState: "packed", Items: packed,
//	})
//
// Flows that wait, and that nobody holds, need no LeaseToken: name the state
// they wait in as FromState. The fencing token is always checked; [Client.Get]
// and [Client.List] return it.
func (c *Client) TransitionMany(ctx context.Context, opt TransitionManyOptions) ([]FlowRecord, error) {
	if len(opt.Items) == 0 {
		return nil, nil
	}
	if err := validateTransitionManyOptions(opt); err != nil {
		return nil, err
	}
	if err := validateFencedItemPartitions(opt.PartitionKey, opt.Items, "FLOW.TRANSITION_MANY"); err != nil {
		return nil, err
	}
	args := []any{"FLOW.TRANSITION_MANY", mixedPartition(opt.PartitionKey), opt.FromState, opt.ToState}
	if err := c.appendEncoded(&args, "PAYLOAD", opt.Payload); err != nil {
		return nil, err
	}
	if opt.RunAtMS != 0 {
		appendOpt(&args, "RUN_AT", opt.RunAtMS)
	}
	appendInt64Ptr(&args, "PRIORITY", opt.Priority)
	appendOpt(&args, "NOW", valueOrNow(opt.NowMS))
	appendBoolPtr(&args, "INDEPENDENT", opt.Independent)
	if err := c.appendNamedValues(&args, opt.NamedValues); err != nil {
		return nil, err
	}
	appendAttributes(&args, nil, opt.AttributesMerge, opt.AttributesDelete)
	appendStateMeta(&args, opt.StateMeta)
	appendFencedItems(&args, opt.PartitionKey, opt.Items, true)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	records, err := recordsOrNil(value, c.codec, len(opt.Items))
	return records, fencedItemRefusals("FLOW.TRANSITION_MANY", opt.Items, err)
}

// RetryMany puts a batch of claimed Flows back for another attempt, like
// [Client.Retry] for each. Use it when the service that all of them need is
// down.
//
//	_, err := client.RetryMany(ctx, ferricstore.RetryManyOptions{
//		Items: jobs,
//		Error: "the payment service is down",
//	})
func (c *Client) RetryMany(ctx context.Context, opt RetryManyOptions) ([]FlowRecord, error) {
	if len(opt.Items) == 0 {
		return nil, nil
	}
	if err := validateRetryManyOptions(opt); err != nil {
		return nil, err
	}
	if err := validateClaimedItemPartitions(opt.PartitionKey, opt.Items, "FLOW.RETRY_MANY"); err != nil {
		return nil, err
	}
	args := []any{"FLOW.RETRY_MANY", mixedPartition(opt.PartitionKey)}
	if err := c.appendEncoded(&args, "ERROR", opt.Error); err != nil {
		return nil, err
	}
	if err := c.appendEncoded(&args, "PAYLOAD", opt.Payload); err != nil {
		return nil, err
	}
	if opt.RunAtMS != 0 {
		appendOpt(&args, "RUN_AT", opt.RunAtMS)
	}
	appendOpt(&args, "NOW", valueOrNow(opt.NowMS))
	appendBoolPtr(&args, "INDEPENDENT", opt.Independent)
	appendAttributes(&args, nil, opt.AttributesMerge, opt.AttributesDelete)
	appendStateMeta(&args, opt.StateMeta)
	appendClaimedItems(&args, opt.PartitionKey, opt.Items)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	records, err := recordsOrNil(value, c.codec, len(opt.Items))
	return records, claimedItemRefusals("FLOW.RETRY_MANY", opt.Items, err)
}

// FailMany ends a batch of claimed Flows as failed, like [Client.Fail] for
// each.
//
//	_, err := client.FailMany(ctx, ferricstore.FailManyOptions{
//		Items: jobs,
//		Error: "the campaign was withdrawn",
//	})
func (c *Client) FailMany(ctx context.Context, opt FailManyOptions) ([]FlowRecord, error) {
	if len(opt.Items) == 0 {
		return nil, nil
	}
	if err := validateFailManyOptions(opt); err != nil {
		return nil, err
	}
	if err := validateClaimedItemPartitions(opt.PartitionKey, opt.Items, "FLOW.FAIL_MANY"); err != nil {
		return nil, err
	}
	args := []any{"FLOW.FAIL_MANY", mixedPartition(opt.PartitionKey)}
	if err := c.appendEncoded(&args, "ERROR", opt.Error); err != nil {
		return nil, err
	}
	if err := c.appendEncoded(&args, "PAYLOAD", opt.Payload); err != nil {
		return nil, err
	}
	appendInt64Ptr(&args, "TTL", opt.TTLMS)
	appendOpt(&args, "NOW", valueOrNow(opt.NowMS))
	appendBoolPtr(&args, "INDEPENDENT", opt.Independent)
	if err := c.appendNamedValues(&args, opt.NamedValues); err != nil {
		return nil, err
	}
	appendAttributes(&args, nil, opt.AttributesMerge, opt.AttributesDelete)
	appendStateMeta(&args, opt.StateMeta)
	appendClaimedItems(&args, opt.PartitionKey, opt.Items)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	records, err := recordsOrNil(value, c.codec, len(opt.Items))
	return records, claimedItemRefusals("FLOW.FAIL_MANY", opt.Items, err)
}

// CancelMany ends a batch of waiting Flows that nobody wants any more, like
// [Client.Cancel] for each.
//
//	_, err := client.CancelMany(ctx, ferricstore.CancelManyOptions{
//		PartitionKey: "tenant-a",
//		Items:        []ferricstore.FencedItem{{ID: "promo-1"}, {ID: "promo-2"}},
//		Reason:       "the sale is over",
//	})
func (c *Client) CancelMany(ctx context.Context, opt CancelManyOptions) ([]FlowRecord, error) {
	if len(opt.Items) == 0 {
		return nil, nil
	}
	if err := validateCancelManyOptions(opt); err != nil {
		return nil, err
	}
	if err := validateFencedItemPartitions(opt.PartitionKey, opt.Items, "FLOW.CANCEL_MANY"); err != nil {
		return nil, err
	}
	args := []any{"FLOW.CANCEL_MANY", mixedPartition(opt.PartitionKey)}
	if err := c.appendEncoded(&args, "REASON", opt.Reason); err != nil {
		return nil, err
	}
	appendInt64Ptr(&args, "TTL", opt.TTLMS)
	appendOpt(&args, "NOW", valueOrNow(opt.NowMS))
	appendBoolPtr(&args, "INDEPENDENT", opt.Independent)
	if err := c.appendNamedValues(&args, opt.NamedValues); err != nil {
		return nil, err
	}
	appendAttributes(&args, nil, opt.AttributesMerge, opt.AttributesDelete)
	appendStateMeta(&args, opt.StateMeta)
	appendFencedItems(&args, opt.PartitionKey, opt.Items, false)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	records, err := recordsOrNil(value, c.codec, len(opt.Items))
	return records, fencedItemRefusals("FLOW.CANCEL_MANY", opt.Items, err)
}

// RunStepsMany writes Flows that are already done: it creates them, takes each
// through its steps and completes it, in one request. No worker sees them. If
// one id is taken, nothing is written and the error does not say which. Use it
// to load finished work with its history from another system, or to measure a
// server.
//
//	err := client.RunStepsMany(ctx, ferricstore.RunStepsManyOptions{
//		Type:         "etl",
//		Worker:       "importer",
//		States:       []string{"extract", "load"},
//		PartitionKey: "2025",
//		Items:        []ferricstore.RunStepsItem{{ID: "etl-2025-01-01"}, {ID: "etl-2025-01-02"}},
//	})
func (c *Client) RunStepsMany(ctx context.Context, opt RunStepsManyOptions) error {
	if len(opt.Items) == 0 {
		return nil
	}
	if err := validateRunStepsManyOptions(opt); err != nil {
		return err
	}
	leaseMS := opt.LeaseMS
	if leaseMS == 0 {
		leaseMS = 30000
	}
	args := []any{"FLOW.RUN_STEPS_MANY", "TYPE", opt.Type}
	if len(opt.States) > 0 {
		args = append(args, "STATES", opt.States)
	} else {
		args = append(args, "STEPS", opt.Steps)
	}
	args = append(args, "WORKER", opt.Worker, "LEASE_MS", leaseMS, "NOW", valueOrNow(opt.NowMS))
	if err := c.appendEncoded(&args, "PAYLOAD", opt.Payload); err != nil {
		return err
	}
	if err := c.appendEncoded(&args, "RESULT", opt.Result); err != nil {
		return err
	}
	appendInt64Ptr(&args, "RETENTION_TTL_MS", opt.RetentionTTLMS)
	args = append(args, "ITEMS", runStepsItems(opt.Items, opt.PartitionKey))
	return c.typedStatus(ctx, args...)
}
