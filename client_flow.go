package ferricstore

import (
	"context"
)

// Create starts one Flow. Use it wherever you would put a message on a queue or
// a row in a jobs table: the server has stored the Flow when Create returns,
// and a worker that claims its type finds it.
//
// It returns nil and no error, unless ReturnRecord asks for the new Flow. An id
// that is taken gives "ERR flow already exists"; with Idempotent the same
// content is accepted again and other content gives "ERR flow idempotency
// conflict".
//
//	_, err := client.Create(ctx, ferricstore.CreateOptions{
//		ID:           "order-1042",
//		Type:         "order",
//		State:        "paid",
//		PartitionKey: "tenant-a",
//		Payload:      "3 books",
//	})
//
// [Queue.Enqueue] and [Workflow.Start] do the same with less to write. For many
// Flows use [Client.CreateMany].
func (c *Client) Create(ctx context.Context, opt CreateOptions) (*FlowRecord, error) {
	if err := validateCreateOptions(opt); err != nil {
		return nil, err
	}
	state := opt.State
	if state == "" {
		state = "queued"
	}
	now := opt.NowMS
	if now == 0 {
		now = nowMS()
	}
	runAt := opt.RunAtMS
	if runAt == 0 {
		runAt = now
	}
	args := []any{"FLOW.CREATE", opt.ID, "TYPE", opt.Type, "STATE", state, "NOW", now}
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	if err := c.appendEncoded(&args, "PAYLOAD", opt.Payload); err != nil {
		return nil, err
	}
	appendOpt(&args, "PARENT_FLOW_ID", opt.ParentFlowID)
	appendOpt(&args, "ROOT_FLOW_ID", opt.RootFlowID)
	appendOpt(&args, "CORRELATION_ID", opt.CorrelationID)
	appendOpt(&args, "RUN_AT", runAt)
	appendInt64Ptr(&args, "PRIORITY", opt.Priority)
	appendBoolPtr(&args, "IDEMPOTENT", opt.Idempotent)
	appendInt64Ptr(&args, "RETENTION_TTL_MS", opt.RetentionTTLMS)
	if err := appendFlowMaxActiveMS(&args, opt.MaxActiveMS); err != nil {
		return nil, err
	}
	appendAttributes(&args, opt.Attributes, nil, nil)
	appendStateMeta(&args, opt.StateMeta)
	if err := c.appendNamedValues(&args, NamedValues{Values: opt.Values, ValueRefs: opt.ValueRefs}); err != nil {
		return nil, err
	}
	value, err := c.typedReplyOrQueue(ctx, !opt.ReturnRecord, args...)
	if err != nil || !opt.ReturnRecord {
		return nil, err
	}
	record, err := recordOrNil(value, c.codec)
	return c.recordOrGet(ctx, record, err, opt.ID, opt.PartitionKey)
}

// Enqueue is [Client.Create] for work that has no states of its own: the Flow
// starts as "queued".
//
//	_, err := client.Enqueue(ctx, ferricstore.CreateOptions{
//		ID:      "welcome-7",
//		Type:    "email",
//		Payload: "Welcome, Ann",
//	})
func (c *Client) Enqueue(ctx context.Context, opt CreateOptions) (*FlowRecord, error) {
	if opt.State == "" {
		opt.State = "queued"
	}
	return c.Create(ctx, opt)
}

// CreateMany starts many Flows in one request, which costs far less than one
// request for each. Use it for imports and nightly jobs.
//
// A batch for one PartitionKey is all or nothing: one id that is taken, and
// none is created. Without a common partition that holds only for Flows that
// the server stores together. It returns nil and no error when all were
// created.
//
//	items := make([]ferricstore.CreateItem, 0, 1000)
//	for n := range 1000 {
//		items = append(items, ferricstore.CreateItem{
//			ID:      fmt.Sprintf("newsletter-12:%d", n),
//			Payload: n, // the number of the subscriber
//		})
//	}
//	_, err := client.CreateMany(ctx, ferricstore.CreateManyOptions{
//		Type:         "newsletter",
//		PartitionKey: "newsletter-12",
//		Items:        items,
//	})
func (c *Client) CreateMany(ctx context.Context, opt CreateManyOptions) ([]FlowRecord, error) {
	if len(opt.Items) == 0 {
		return nil, nil
	}
	if err := validateCreateManyOptions(opt); err != nil {
		return nil, err
	}
	mixed, err := createManyPartitionMode(opt.PartitionKey, opt.Items)
	if err != nil {
		return nil, err
	}
	state := opt.State
	if state == "" {
		state = "queued"
	}
	now := opt.NowMS
	if now == 0 {
		now = nowMS()
	}
	runAt := opt.RunAtMS
	if runAt == 0 {
		runAt = now
	}
	wirePartition := opt.PartitionKey
	if mixed {
		wirePartition = "MIXED"
	} else if wirePartition == "" {
		wirePartition = "AUTO"
	}
	if records, ok, err := c.tryCreateManyNativeCompact(ctx, opt, state, now, runAt, mixed, wirePartition); ok || err != nil {
		return records, err
	}
	args := []any{"FLOW.CREATE_MANY", wirePartition, "TYPE", opt.Type, "STATE", state, "NOW", now}
	appendOpt(&args, "RUN_AT", runAt)
	appendInt64Ptr(&args, "PRIORITY", opt.Priority)
	appendBoolPtr(&args, "IDEMPOTENT", opt.Idempotent)
	appendBoolPtr(&args, "INDEPENDENT", opt.Independent)
	appendInt64Ptr(&args, "RETENTION_TTL_MS", opt.RetentionTTLMS)
	if err := appendFlowMaxActiveMS(&args, opt.MaxActiveMS); err != nil {
		return nil, err
	}
	appendAttributes(&args, opt.Attributes, nil, nil)
	appendStateMeta(&args, opt.StateMeta)
	mappedItems := anyCreateItemMaxActive(opt.Items) ||
		anyCreateItemAttributes(opt.Items) || anyCreateItemStateMeta(opt.Items)
	extended := anyCreateItemValues(opt.Items)
	if mappedItems {
		args = append(args, "ITEMS_MAPS", len(opt.Items))
		for _, item := range opt.Items {
			mapped, err := c.createManyItemMap(item, opt)
			if err != nil {
				return nil, err
			}
			args = append(args, mapped)
		}
	} else if extended {
		args = append(args, "ITEMS_EXT", len(opt.Items))
		for _, item := range opt.Items {
			partition := "-"
			if mixed {
				partition = item.PartitionKey
			}
			encoded, err := c.encode(item.Payload)
			if err != nil {
				return nil, err
			}
			args = append(args, item.ID, partition, encoded)
			if err := c.appendNamedCounts(&args, mergeValues(opt.Values, item.Values), mergeRefs(opt.ValueRefs, item.ValueRefs)); err != nil {
				return nil, err
			}
		}
	} else {
		if err := c.appendNamedValues(&args, NamedValues{Values: opt.Values, ValueRefs: opt.ValueRefs}); err != nil {
			return nil, err
		}
		args = append(args, "ITEMS")
		for _, item := range opt.Items {
			encoded, err := c.encode(item.Payload)
			if err != nil {
				return nil, err
			}
			if mixed {
				args = append(args, item.ID, item.PartitionKey, encoded)
			} else {
				args = append(args, item.ID, encoded)
			}
		}
	}
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	return recordsOrNil(value, c.codec, len(opt.Items))
}

// EnqueueMany is [Client.CreateMany] for work that has no states of its own:
// the Flows start as "queued".
//
//	_, err := client.EnqueueMany(ctx, ferricstore.CreateManyOptions{
//		Type:         "thumbnail",
//		PartitionKey: "album-9",
//		Items: []ferricstore.CreateItem{
//			{ID: "photo-1", Payload: "s3://photos/1.jpg"},
//			{ID: "photo-2", Payload: "s3://photos/2.jpg"},
//		},
//	})
func (c *Client) EnqueueMany(ctx context.Context, opt CreateManyOptions) ([]FlowRecord, error) {
	if opt.State == "" {
		opt.State = "queued"
	}
	return c.CreateMany(ctx, opt)
}

func (c *Client) appendNamedCounts(args *[]any, values map[string]any, refs map[string]string) error {
	*args = append(*args, len(values))
	if keys := deterministicMapKeysForCodec(values, c.codec); keys != nil {
		for _, name := range keys {
			encoded, err := c.encode(values[name])
			if err != nil {
				return err
			}
			*args = append(*args, name, encoded)
		}
	} else {
		for name, value := range values {
			encoded, err := c.encode(value)
			if err != nil {
				return err
			}
			*args = append(*args, name, encoded)
		}
	}
	*args = append(*args, len(refs))
	for name, ref := range refs {
		*args = append(*args, name, ref)
	}
	return nil
}

// Signal tells a Flow that something happened outside: the customer paid, a
// person approved, a webhook came. It needs no lease. The signal goes into the
// history, can leave named values, and can move a waiting Flow to its next
// state.
//
//	// In the webhook of the payment provider. The order waits in a state that
//	// no worker claims.
//	_, err := client.Signal(ctx, ferricstore.SignalOptions{
//		ID:             "order-1042",
//		PartitionKey:   "tenant-a", // as it was created
//		Signal:         "paid",
//		IdempotencyKey: "evt_81",
//		IfStates:       []string{"awaiting_payment"},
//		TransitionTo:   "paid",
//	})
//
// A Flow in another state gives "ERR flow state mismatch", and one that does
// not exist "ERR flow not found". When the provider calls twice, ferricstore2
// answers the second call like the first; FerricStore answers a repeated signal
// that moved the Flow with "ERR flow state mismatch", so look at the state
// before you treat that as a failure.
func (c *Client) Signal(ctx context.Context, opt SignalOptions) (any, error) {
	if err := validateSignalOptions(opt); err != nil {
		return nil, err
	}
	args := []any{"FLOW.SIGNAL", opt.ID, "SIGNAL", opt.Signal}
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	appendOpt(&args, "IDEMPOTENCY", opt.IdempotencyKey)
	for _, state := range opt.IfStates {
		appendOpt(&args, "IF_STATE", state)
	}
	appendOpt(&args, "TRANSITION_TO", opt.TransitionTo)
	if opt.RunAtMS != 0 {
		appendOpt(&args, "RUN_AT", opt.RunAtMS)
	}
	now := opt.NowMS
	if now == 0 {
		now = nowMS()
	}
	appendOpt(&args, "NOW", now)
	if err := c.appendNamedValues(&args, opt.NamedValues); err != nil {
		return nil, err
	}
	return c.typedReply(ctx, args...)
}

// FlowSignal is another name for [Client.Signal].
//
//	_, err := client.FlowSignal(ctx, ferricstore.SignalOptions{ID: "ticket-1", Signal: "customer_wrote"})
func (c *Client) FlowSignal(ctx context.Context, opt SignalOptions) (any, error) {
	return c.Signal(ctx, opt)
}

// StartAndClaim creates a Flow that the caller holds from the start. Use it
// when the work happens where it is asked for, such as in a request handler or
// an agent's run, and another worker should take over if this process dies. It
// returns the Flow with its lease token and fencing token.
//
//	run, err := client.StartAndClaim(ctx, ferricstore.StartAndClaimOptions{
//		ID: "chat-1042", Type: "assistant", InitialState: "plan", Worker: "web-7",
//		Payload: "Book me a table for two",
//	})
//	if err != nil {
//		return err
//	}
//	// Answer the question here, then:
//	_, err = client.Complete(ctx, ferricstore.CompleteOptions{
//		ID: run.ID, LeaseToken: run.LeaseToken, FencingToken: run.FencingToken,
//		PartitionKey: run.PartitionKey, Result: "a table at 8",
//	})
func (c *Client) StartAndClaim(ctx context.Context, opt StartAndClaimOptions) (*FlowRecord, error) {
	if err := validateStartAndClaimOptions(opt); err != nil {
		return nil, err
	}
	leaseMS := opt.LeaseMS
	if leaseMS == 0 {
		leaseMS = 30000
	}
	now := opt.NowMS
	if now == 0 {
		now = nowMS()
	}
	args := []any{
		"FLOW.START_AND_CLAIM", opt.ID,
		"TYPE", opt.Type,
		"INITIAL_STATE", opt.InitialState,
		"WORKER", opt.Worker,
		"LEASE_MS", leaseMS,
		"NOW", now,
	}
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	if err := c.appendEncoded(&args, "PAYLOAD", opt.Payload); err != nil {
		return nil, err
	}
	appendOpt(&args, "PARENT_FLOW_ID", opt.ParentFlowID)
	appendOpt(&args, "ROOT_FLOW_ID", opt.RootFlowID)
	appendOpt(&args, "CORRELATION_ID", opt.CorrelationID)
	appendInt64Ptr(&args, "PRIORITY", opt.Priority)
	appendInt64Ptr(&args, "RETENTION_TTL_MS", opt.RetentionTTLMS)
	if err := appendFlowMaxActiveMS(&args, opt.MaxActiveMS); err != nil {
		return nil, err
	}
	appendAttributes(&args, opt.Attributes, nil, nil)
	appendStateMeta(&args, opt.StateMeta)
	if err := c.appendNamedValues(&args, NamedValues{Values: opt.Values, ValueRefs: opt.ValueRefs}); err != nil {
		return nil, err
	}
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	record, err := recordOrNil(value, c.codec)
	record, err = c.recordOrGet(ctx, record, err, opt.ID, opt.PartitionKey)
	// The caller sent the payload: a record that left it out gets it back.
	if record != nil && record.PayloadOmitted && record.Payload == nil && opt.Payload != nil {
		record.Payload = opt.Payload
	}
	return record, err
}

// ClaimDue takes Flows that are due, highest priority first, and returns them
// with their payloads. Each is held by the worker until its lease runs out;
// before that, finish it with [Client.Complete], [Client.Retry], [Client.Fail]
// or [Client.Transition], or hold it longer with [Client.ExtendLease]. When
// nothing is due it returns an empty list and no error.
//
//	jobs, err := client.ClaimDue(ctx, ferricstore.ClaimDueOptions{
//		Type:   "email",
//		Worker: "mailer-1",
//		Limit:  10,
//	})
//	if err != nil {
//		return err
//	}
//	for _, job := range jobs {
//		if err := sendEmail(ctx, job.Payload); err != nil {
//			return err
//		}
//	}
//
// A claim that names no partition gets only Flows that were created without
// one; use the partition "ANY" to take from all. A [QueueWorker] does the
// claiming, the retries and the completing for you.
func (c *Client) ClaimDue(ctx context.Context, opt ClaimDueOptions) ([]FlowRecord, error) {
	value, err := c.claimDue(ctx, opt)
	if err != nil {
		return nil, err
	}
	if err := validateFlowResponseLimit("FLOW.CLAIM_DUE", value, opt.Limit); err != nil {
		return nil, err
	}
	records, err := recordsFromNative(value, c.codec)
	if err != nil {
		return nil, err
	}
	return records, c.hydrateOmittedPayloads(ctx, records, opt.Payload, opt.PayloadMaxBytes)
}

// ClaimJobs is [Client.ClaimDue] in a short form: ids and tokens, without
// payloads. Use it when the id says all, or when the payloads are fetched
// elsewhere. The result goes straight into [Client.CompleteMany].
//
//	jobs, err := client.ClaimJobs(ctx, ferricstore.ClaimDueOptions{
//		Type:         "reindex",
//		Worker:       "indexer-1",
//		Limit:        100,
//		IncludeState: true, // fill RunState, which Advance and Step need
//	})
func (c *Client) ClaimJobs(ctx context.Context, opt ClaimDueOptions) ([]ClaimedItem, error) {
	opt.JobOnly = true
	value, err := c.claimDue(ctx, opt)
	if err != nil {
		return nil, err
	}
	if err := validateFlowResponseLimit("FLOW.CLAIM_DUE", value, opt.Limit); err != nil {
		return nil, err
	}
	return claimedItemsFromNative(value, c.codec)
}

func (c *Client) claimDue(ctx context.Context, opt ClaimDueOptions) (any, error) {
	if err := validateClaimDueOptions(opt); err != nil {
		return nil, err
	}
	leaseMS := opt.LeaseMS
	if leaseMS == 0 {
		leaseMS = 30000
	}
	limit := opt.Limit
	if limit == 0 {
		limit = 1
	}
	now := opt.NowMS
	if now == 0 {
		now = nowMS()
	}
	args := []any{"FLOW.CLAIM_DUE", opt.Type}
	if len(opt.States) > 0 {
		for _, state := range opt.States {
			appendOpt(&args, "STATE", state)
		}
	} else {
		appendOpt(&args, "STATE", opt.State)
	}
	args = append(args, "WORKER", opt.Worker, "LEASE_MS", leaseMS, "LIMIT", limit)
	appendOpt(&args, "NOW", now)
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	if len(opt.PartitionKeys) > 0 {
		args = append(args, "PARTITIONS", len(opt.PartitionKeys))
		for _, key := range opt.PartitionKeys {
			args = append(args, key)
		}
	}
	appendInt64Ptr(&args, "PRIORITY", opt.Priority)
	if value, ok, err := c.tryClaimDueNativeCompact(ctx, opt, leaseMS, limit); ok || err != nil {
		return value, err
	}
	if opt.JobOnly {
		if opt.IncludeState {
			if boolDefault(opt.IncludeAttributes, true) {
				appendOpt(&args, "RETURN", "JOBS_COMPACT_STATE_ATTRS")
			} else {
				appendOpt(&args, "RETURN", "JOBS_COMPACT_STATE")
			}
		} else if boolDefault(opt.IncludeAttributes, true) {
			appendOpt(&args, "RETURN", "JOBS_COMPACT_ATTRS")
		} else {
			appendOpt(&args, "RETURN", "JOBS_COMPACT")
		}
	} else {
		appendOpt(&args, "RETURN", "RECORDS")
	}
	appendInt64Ptr(&args, "BLOCK", opt.BlockMS)
	appendPayloadRead(&args, opt.Payload, opt.PayloadMaxBytes)
	appendValueReturn(&args, opt.Values)
	appendBoolPtr(&args, "RECLAIM_EXPIRED", opt.ReclaimExpired)
	appendInt64Ptr(&args, "RECLAIM_RATIO", opt.ReclaimRatio)
	appendClaimPreference(&args, opt.PreferPartitions, opt.PreferWindowMS)
	appendOpt(&args, "FORK_GROUP", opt.ForkGroup)
	appendOpt(&args, "FORK_ARM", opt.ForkArm)
	return c.typedReply(ctx, args...)
}

// Reclaim takes over only Flows whose lease ran out, never fresh work.
// [Client.ClaimDue] takes those too, so most programs never need Reclaim: use
// it for a process of its own that looks after what crashed workers left, for
// example to log it.
//
//	left, err := client.Reclaim(ctx, ferricstore.ReclaimOptions{
//		Type: "video", Worker: "janitor", Limit: 20,
//	})
//	if err != nil {
//		return err
//	}
//	for _, job := range left {
//		slog.Warn("a worker lost its lease", "flow", job.ID, "attempts", job.Raw["attempts"])
//	}
//
// The Flows are held by the caller now: finish them, or give them back with
// [Client.Retry].
func (c *Client) Reclaim(ctx context.Context, opt ReclaimOptions) ([]FlowRecord, error) {
	value, err := c.reclaim(ctx, opt)
	if err != nil {
		return nil, err
	}
	if err := validateFlowResponseLimit("FLOW.RECLAIM", value, opt.Limit); err != nil {
		return nil, err
	}
	records, err := recordsFromNative(value, c.codec)
	if err != nil {
		return nil, err
	}
	return records, c.hydrateOmittedPayloads(ctx, records, opt.Payload, opt.PayloadMaxBytes)
}

// ReclaimJobs is [Client.Reclaim] in the short form of [Client.ClaimJobs],
// without payloads.
//
//	left, err := client.ReclaimJobs(ctx, ferricstore.ReclaimOptions{
//		Type: "video", Worker: "janitor", Limit: 100,
//	})
func (c *Client) ReclaimJobs(ctx context.Context, opt ReclaimOptions) ([]ClaimedItem, error) {
	opt.JobOnly = true
	value, err := c.reclaim(ctx, opt)
	if err != nil {
		return nil, err
	}
	if err := validateFlowResponseLimit("FLOW.RECLAIM", value, opt.Limit); err != nil {
		return nil, err
	}
	return claimedItemsFromNative(value, c.codec)
}

func (c *Client) reclaim(ctx context.Context, opt ReclaimOptions) (any, error) {
	if err := validateReclaimOptions(opt); err != nil {
		return nil, err
	}
	leaseMS := opt.LeaseMS
	if leaseMS == 0 {
		leaseMS = 30000
	}
	limit := opt.Limit
	if limit == 0 {
		limit = 1
	}
	now := opt.NowMS
	if now == 0 {
		now = nowMS()
	}
	args := []any{"FLOW.RECLAIM", opt.Type, "WORKER", opt.Worker, "LEASE_MS", leaseMS, "LIMIT", limit, "NOW", now}
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	if len(opt.PartitionKeys) > 0 {
		args = append(args, "PARTITIONS", len(opt.PartitionKeys))
		for _, key := range opt.PartitionKeys {
			args = append(args, key)
		}
	}
	appendInt64Ptr(&args, "PRIORITY", opt.Priority)
	if opt.JobOnly {
		if boolDefault(opt.IncludeAttributes, true) {
			appendOpt(&args, "RETURN", "JOBS_COMPACT_ATTRS")
		} else {
			appendOpt(&args, "RETURN", "JOBS_COMPACT")
		}
	} else {
		appendOpt(&args, "RETURN", "RECORDS")
	}
	appendPayloadRead(&args, opt.Payload, opt.PayloadMaxBytes)
	appendValueReturn(&args, opt.Values)
	appendClaimPreference(&args, opt.PreferPartitions, opt.PreferWindowMS)
	return c.typedReply(ctx, args...)
}
