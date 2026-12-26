package ferricstore

import "context"

// ExtendLease holds a claimed Flow for another leaseMS milliseconds from now.
// The workers of this package do it for you. In a loop of your own call it now
// and then during long work, such as every 10 seconds for a lease of 30: a short
// lease finds a crash quickly, and long work still finishes.
//
//	ctx, stop := context.WithCancel(ctx)
//	defer stop() // the work is done
//	go func() {
//		ticker := time.NewTicker(10 * time.Second)
//		defer ticker.Stop()
//		for {
//			select {
//			case <-ctx.Done():
//				return
//			case <-ticker.C:
//			}
//			if _, err := client.ExtendLease(ctx, job.ID, job.LeaseToken, job.FencingToken, 30_000, job.PartitionKey); err != nil {
//				stop() // the lease may be lost: end the work that uses ctx
//				return
//			}
//		}
//	}()
//
// It returns the Flow; the tokens stay the same. "ERR stale flow lease" means
// that the Flow is not yours any more, and another worker may have it.
func (c *Client) ExtendLease(ctx context.Context, id, leaseToken string, fencingToken, leaseMS int64, partitionKey string) (*FlowRecord, error) {
	if err := validateExtendLease(id, leaseToken, fencingToken, leaseMS); err != nil {
		return nil, err
	}
	args := []any{"FLOW.EXTEND_LEASE", id, leaseToken, "FENCING", fencingToken, "LEASE_MS", leaseMS}
	appendOpt(&args, "PARTITION", partitionKey)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	return recordOrNil(value, c.codec)
}

// Transition moves a Flow to another state, where the next worker takes it.
// This is how work goes through steps: an order from "paid" to "packed" to
// "shipped". A Flow that you hold is let go by it.
//
//	_, err := client.Transition(ctx, ferricstore.TransitionOptions{
//		ID: job.ID, LeaseToken: job.LeaseToken, FencingToken: job.FencingToken,
//		PartitionKey: job.PartitionKey,
//		FromState:    "running",
//		ToState:      "packed",
//		Payload:      "box 12",
//	})
//
// It returns nil and no error, unless ReturnRecord asks for the Flow. "ERR flow
// wrong state" means the Flow is not in FromState, and "ERR stale flow lease"
// that you no longer hold it. To keep holding the Flow through its next step,
// use [Client.Advance].
func (c *Client) Transition(ctx context.Context, opt TransitionOptions) (*FlowRecord, error) {
	if err := validateTransitionOptions(opt); err != nil {
		return nil, markLocalOutcomeError(err)
	}
	args := []any{"FLOW.TRANSITION", opt.ID, opt.FromState, opt.ToState}
	appendOpt(&args, "LEASE_TOKEN", opt.LeaseToken)
	args = append(args, "FENCING", opt.FencingToken)
	appendTime(&args, "NOW", opt.NowMS)
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	if err := c.appendEncoded(&args, "PAYLOAD", opt.Payload); err != nil {
		return nil, err
	}
	appendTime(&args, "RUN_AT", opt.RunAtMS)
	appendInt64Ptr(&args, "PRIORITY", opt.Priority)
	if err := c.appendNamedValues(&args, opt.NamedValues); err != nil {
		return nil, err
	}
	appendAttributes(&args, nil, opt.AttributesMerge, opt.AttributesDelete)
	appendStateMeta(&args, opt.StateMeta)
	value, err := c.typedReplyOrQueue(ctx, !opt.ReturnRecord, args...)
	if err != nil || !opt.ReturnRecord {
		return nil, err
	}
	record, err := recordOrNil(value, c.codec)
	return c.recordOrGet(ctx, record, err, opt.ID, opt.PartitionKey)
}

// StepContinue moves a held Flow to its next step and returns it with new
// tokens.
//
//	next, err := client.StepContinue(ctx, ferricstore.StepContinueOptions{
//		ID: job.ID, LeaseToken: job.LeaseToken, FencingToken: job.FencingToken,
//		PartitionKey: job.PartitionKey, FromState: "collect", ToState: "render",
//	})
//
// Deprecated: use [Client.Advance] to change only the state, or [Client.Step]
// to store the result of the work with it.
func (c *Client) StepContinue(ctx context.Context, opt StepContinueOptions) (*FlowRecord, error) {
	if err := validateStepContinueOptions(opt); err != nil {
		return nil, err
	}
	leaseMS := opt.LeaseMS
	if leaseMS == 0 {
		leaseMS = 30000
	}
	args := []any{
		"FLOW.STEP_CONTINUE", opt.ID, opt.LeaseToken, opt.FromState, opt.ToState,
		"FENCING", opt.FencingToken,
		"LEASE_MS", leaseMS,
	}
	appendTime(&args, "NOW", opt.NowMS)
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	appendOpt(&args, "WORKER", opt.Worker)
	if err := c.appendEncoded(&args, "PAYLOAD", opt.Payload); err != nil {
		return nil, err
	}
	if err := c.appendNamedValues(&args, opt.NamedValues); err != nil {
		return nil, err
	}
	appendAttributes(&args, nil, opt.AttributesMerge, opt.AttributesDelete)
	appendStateMeta(&args, opt.StateMeta)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	return recordOrNil(value, c.codec)
}

// Complete says that the work is done, and stores its result. The Flow ends as
// "completed": no worker gets it again, and it stays readable until its
// retention is over.
//
//	_, err := client.Complete(ctx, ferricstore.CompleteOptions{
//		ID: job.ID, LeaseToken: job.LeaseToken, FencingToken: job.FencingToken,
//		PartitionKey: job.PartitionKey,
//		Result:       "label 9Z",
//	})
//	if err != nil && strings.Contains(err.Error(), "stale flow lease") {
//		// The lease ran out while we worked: another worker has the Flow now.
//		return nil
//	}
//
// Completing twice with the same tokens is not an error, so the call may be
// repeated after a lost connection. The returned record is nil, unless
// ReturnRecord asks for it.
func (c *Client) Complete(ctx context.Context, opt CompleteOptions) (*FlowRecord, error) {
	if err := validateCompleteOptions(opt); err != nil {
		return nil, markLocalOutcomeError(err)
	}
	args := []any{"FLOW.COMPLETE", opt.ID, opt.LeaseToken, "FENCING", opt.FencingToken}
	appendTime(&args, "NOW", opt.NowMS)
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	if err := c.appendEncoded(&args, "RESULT", opt.Result); err != nil {
		return nil, err
	}
	if err := c.appendEncoded(&args, "PAYLOAD", opt.Payload); err != nil {
		return nil, err
	}
	appendInt64Ptr(&args, "TTL", opt.TTLMS)
	if err := c.appendNamedValues(&args, opt.NamedValues); err != nil {
		return nil, err
	}
	appendAttributes(&args, nil, opt.AttributesMerge, opt.AttributesDelete)
	appendStateMeta(&args, opt.StateMeta)
	value, err := c.typedReplyOrQueue(ctx, !opt.ReturnRecord, args...)
	if err != nil || !opt.ReturnRecord {
		return nil, err
	}
	record, err := recordOrNil(value, c.codec)
	return c.recordOrGet(ctx, record, err, opt.ID, opt.PartitionKey)
}

// Retry says that the work failed but is worth another try: the mail server did
// not answer, or the API was busy. The Flow goes back to the state it was
// claimed from and waits, longer after each attempt. When the attempts of the
// policy are used up it ends as "failed", or goes to the policy's ExhaustedTo;
// Retry returns no error then either.
//
//	if err := sendEmail(ctx, record.Payload); err != nil {
//		_, err = client.Retry(ctx, ferricstore.RetryOptions{
//			ID: record.ID, LeaseToken: record.LeaseToken, FencingToken: record.FencingToken,
//			PartitionKey: record.PartitionKey,
//			Error:        err.Error(),
//		})
//		return err
//	}
//
// Use [Client.Release] when nothing is wrong with the work and only this worker
// cannot do it now, and [Client.Fail] when another try would not help.
func (c *Client) Retry(ctx context.Context, opt RetryOptions) (*FlowRecord, error) {
	if err := validateRetryOptions(opt); err != nil {
		return nil, markLocalOutcomeError(err)
	}
	args := []any{"FLOW.RETRY", opt.ID, opt.LeaseToken, "FENCING", opt.FencingToken}
	appendTime(&args, "NOW", opt.NowMS)
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	if err := c.appendEncoded(&args, "ERROR", opt.Error); err != nil {
		return nil, err
	}
	if err := c.appendEncoded(&args, "PAYLOAD", opt.Payload); err != nil {
		return nil, err
	}
	appendTime(&args, "RUN_AT", opt.RunAtMS)
	appendAttributes(&args, nil, opt.AttributesMerge, opt.AttributesDelete)
	appendStateMeta(&args, opt.StateMeta)
	value, err := c.typedReplyOrQueue(ctx, !opt.ReturnRecord, args...)
	if err != nil || !opt.ReturnRecord {
		return nil, err
	}
	record, err := recordOrNil(value, c.codec)
	return c.recordOrGet(ctx, record, err, opt.ID, opt.PartitionKey)
}

// Fail says that the work failed and another try would not help: the card is
// stolen, or the file is not an image. The Flow ends as "failed" with the
// error. [Client.Rewind] can start it again once the cause is mended.
//
//	_, err := client.Fail(ctx, ferricstore.FailOptions{
//		ID: job.ID, LeaseToken: job.LeaseToken, FencingToken: job.FencingToken,
//		PartitionKey: job.PartitionKey,
//		Error:        "the upload is not an image",
//	})
func (c *Client) Fail(ctx context.Context, opt FailOptions) (*FlowRecord, error) {
	if err := validateFailOptions(opt); err != nil {
		return nil, markLocalOutcomeError(err)
	}
	args := []any{"FLOW.FAIL", opt.ID, opt.LeaseToken, "FENCING", opt.FencingToken}
	appendTime(&args, "NOW", opt.NowMS)
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	if err := c.appendEncoded(&args, "ERROR", opt.Error); err != nil {
		return nil, err
	}
	if err := c.appendEncoded(&args, "PAYLOAD", opt.Payload); err != nil {
		return nil, err
	}
	appendInt64Ptr(&args, "TTL", opt.TTLMS)
	if err := c.appendNamedValues(&args, opt.NamedValues); err != nil {
		return nil, err
	}
	appendAttributes(&args, nil, opt.AttributesMerge, opt.AttributesDelete)
	appendStateMeta(&args, opt.StateMeta)
	value, err := c.typedReplyOrQueue(ctx, !opt.ReturnRecord, args...)
	if err != nil || !opt.ReturnRecord {
		return nil, err
	}
	record, err := recordOrNil(value, c.codec)
	return c.recordOrGet(ctx, record, err, opt.ID, opt.PartitionKey)
}

// Cancel ends a Flow because nobody wants it any more. It works on a waiting
// Flow, and on one that a worker holds if you pass the lease token that
// [Client.Get] returns; the worker finds out when its next call is refused.
//
//	order, err := client.Get(ctx, "order-1042", "tenant-a", nil)
//	if err != nil || order == nil {
//		return err
//	}
//	_, err = client.Cancel(ctx, ferricstore.CancelOptions{
//		ID: order.ID, PartitionKey: order.PartitionKey,
//		FencingToken: order.FencingToken, LeaseToken: order.LeaseToken,
//		Reason: "the customer changed their mind",
//	})
func (c *Client) Cancel(ctx context.Context, opt CancelOptions) (*FlowRecord, error) {
	if err := validateCancelOptions(opt); err != nil {
		return nil, err
	}
	args := []any{"FLOW.CANCEL", opt.ID, "FENCING", opt.FencingToken}
	appendTime(&args, "NOW", opt.NowMS)
	appendOpt(&args, "LEASE_TOKEN", opt.LeaseToken)
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	if err := c.appendEncoded(&args, "REASON", opt.Reason); err != nil {
		return nil, err
	}
	appendInt64Ptr(&args, "TTL", opt.TTLMS)
	if err := c.appendNamedValues(&args, opt.NamedValues); err != nil {
		return nil, err
	}
	appendAttributes(&args, nil, opt.AttributesMerge, opt.AttributesDelete)
	appendStateMeta(&args, opt.StateMeta)
	value, err := c.typedReplyOrQueue(ctx, !opt.ReturnRecord, args...)
	if err != nil || !opt.ReturnRecord {
		return nil, err
	}
	record, err := recordOrNil(value, c.codec)
	return c.recordOrGet(ctx, record, err, opt.ID, opt.PartitionKey)
}

// Rewind puts a Flow back to where it was at an event of its history, with the
// state and the payload it had then. Use it to run failed Flows again after you
// fixed what broke them.
//
//	events, err := client.History(ctx, ferricstore.HistoryOptions{ID: "invoice-7"})
//	if err != nil || len(events) == 0 {
//		return err
//	}
//	created := events[0].([]any)[0].([]byte) // the id of the first event
//	_, err = client.Rewind(ctx, ferricstore.RewindOptions{
//		ID: "invoice-7", ToEvent: string(created), ExpectState: "failed",
//	})
//
// It is refused while a worker holds the Flow, and for a Flow that has a parent
// or children. To try copies and leave the Flow alone, use [Client.Fork].
func (c *Client) Rewind(ctx context.Context, opt RewindOptions) (*FlowRecord, error) {
	if err := validateRewindOptions(opt); err != nil {
		return nil, err
	}
	args := []any{"FLOW.REWIND", opt.ID, "TO_EVENT", opt.ToEvent}
	appendTime(&args, "NOW", opt.NowMS)
	if err := c.appendEncoded(&args, "REASON", opt.Reason); err != nil {
		return nil, err
	}
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	appendOpt(&args, "EXPECT_STATE", opt.ExpectState)
	appendTime(&args, "RUN_AT", opt.RunAtMS)
	value, err := c.typedReplyOrQueue(ctx, !opt.ReturnRecord, args...)
	if err != nil || !opt.ReturnRecord {
		return nil, err
	}
	record, err := recordOrNil(value, c.codec)
	return c.recordOrGet(ctx, record, err, opt.ID, opt.PartitionKey)
}
