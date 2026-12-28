package ferricstore

import (
	"context"
	"errors"
	"fmt"
)

// Get reads one Flow: where it is, who holds it and what is stored with it. It
// returns nil and no error when there is none. A Flow that was created in a
// named partition is found only with that partitionKey; values names the named
// values to bring along.
//
//	order, err := client.Get(ctx, "order-1042", "tenant-a", []string{"address"})
//	if err != nil {
//		return err
//	}
//	if order == nil {
//		return errors.New("no such order")
//	}
//	fmt.Println(order.State, order.Values["address"])
//
// The payload, the result and the error do not come with it;
// [Client.GetWithPayload] brings them.
func (c *Client) Get(ctx context.Context, id string, partitionKey string, values []string) (*FlowRecord, error) {
	return c.get(ctx, id, partitionKey, values, false)
}

func (c *Client) get(ctx context.Context, id, partitionKey string, values []string, payload bool) (*FlowRecord, error) {
	if err := validateFlowGet(id, values); err != nil {
		return nil, err
	}
	args := []any{"FLOW.GET", id}
	appendOpt(&args, "PARTITION", partitionKey)
	if payload {
		args = append(args, "PAYLOAD")
	}
	appendValueReturn(&args, values)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	return recordOrNil(value, c.codec)
}

func (c *Client) recordOrGet(ctx context.Context, record *FlowRecord, err error, id, partitionKey string) (*FlowRecord, error) {
	if err != nil || record != nil {
		return record, err
	}
	record, err = c.Get(ctx, id, partitionKey, nil)
	if err != nil {
		return nil, err
	}
	if record == nil {
		return nil, fmt.Errorf("FLOW command succeeded but record %q was not found", id)
	}
	return record, nil
}

// List returns Flows of one type in one partition, by default those in the
// state "queued", ordered by their last change. Use it for a page of a
// dashboard. It returns at most 100; for more, page through [Client.FlowQuery].
//
//	waiting, err := client.List(ctx, "order", ferricstore.ReadOptions{
//		PartitionKey: "tenant-a",
//		State:        "awaiting_payment",
//		Count:        ferricstore.Int(20),
//	})
//
// opt.PartitionKey is needed. The type "any" and the state "any" need an
// attribute to search by. IncludeCold and ConsistentProjection are refused.
func (c *Client) List(ctx context.Context, flowType string, opt ReadOptions) ([]FlowRecord, error) {
	query, params, err := buildFlowListQuery(flowType, opt)
	if err != nil {
		return nil, err
	}
	return c.executeFlowRecordQuery(ctx, query, params, flowQueryReadLimit(opt.Count))
}

// Search returns the Flows of one partition that have the given attributes or
// state facts, ordered by their last change, at most 100. The policy of the
// type must name them in IndexedAttributes or IndexedStateMeta.
//
//	orders, err := client.Search(ctx, ferricstore.SearchOptions{
//		Type:         "order",
//		PartitionKey: "tenant-a",
//		Attributes:   map[string]any{"region": "eu"},
//	})
func (c *Client) Search(ctx context.Context, opt SearchOptions) ([]FlowRecord, error) {
	query, params, err := buildFlowSearchQuery(opt)
	if err != nil {
		return nil, err
	}
	return c.executeFlowRecordQuery(ctx, query, params, flowQueryReadLimit(opt.Count))
}

// Exists says whether a type has any Flow in one state, "queued" unless
// opt.State says otherwise. An empty partition looks at Flows that were created
// without one.
//
//	busy, err := client.Exists(ctx, "import", ferricstore.ReadOptions{State: "running"})
//	if err != nil {
//		return err
//	}
//	if busy {
//		return errors.New("an import is running already")
//	}
func (c *Client) Exists(ctx context.Context, flowType string, opt ReadOptions) (bool, error) {
	opt.Count = nil
	stats, err := c.Stats(ctx, flowType, opt)
	if err != nil {
		return false, err
	}
	count, err := statsCount(stats)
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

// Terminals returns Flows of one type that have ended, ordered by their last
// change, at most 100. opt.State limits it to "completed", "failed" or
// "cancelled".
//
//	dayAgo := now.Add(-24 * time.Hour).UnixMilli()
//	ended, err := client.Terminals(ctx, "order", ferricstore.ReadOptions{
//		PartitionKey: "tenant-a",
//		FromMS:       &dayAgo,
//	})
func (c *Client) Terminals(ctx context.Context, flowType string, opt ReadOptions) ([]FlowRecord, error) {
	query, params, err := buildFlowTerminalQuery(flowType, opt)
	if err != nil {
		return nil, err
	}
	return c.executeFlowRecordQuery(ctx, query, params, flowQueryReadLimit(opt.Count))
}

// Failures returns the failed Flows of one type, ordered by their last change,
// at most 100. Use it for the list a person works through in the morning.
//
//	failed, err := client.Failures(ctx, "payment", ferricstore.ReadOptions{
//		PartitionKey: "tenant-a",
//		Rev:          ferricstore.Bool(true), // the latest first
//	})
//	if err != nil {
//		return err
//	}
//	for _, flow := range failed {
//		fmt.Println(flow.ID, string(flow.Raw["error_ref"].([]byte)))
//	}
func (c *Client) Failures(ctx context.Context, flowType string, opt ReadOptions) ([]FlowRecord, error) {
	query, params, err := buildFlowFailureQuery(flowType, opt)
	if err != nil {
		return nil, err
	}
	return c.executeFlowRecordQuery(ctx, query, params, flowQueryReadLimit(opt.Count))
}

// ByParent returns the children of one Flow, at most 100. Use it to see how far
// they are; to read their results use [Client.ChildResults].
//
//	parcels, err := client.ByParent(ctx, "order-1042", ferricstore.ReadOptions{PartitionKey: "tenant-a"})
//
// State, TerminalOnly and Attributes keep only some of them.
func (c *Client) ByParent(ctx context.Context, parentFlowID string, opt ReadOptions) ([]FlowRecord, error) {
	query, params, err := buildFlowLineageQuery("parent_flow_id", parentFlowID, opt)
	if err != nil {
		return nil, err
	}
	return c.executeFlowRecordQuery(ctx, query, params, flowQueryReadLimit(opt.Count))
}

// ByRoot returns a whole family: the Flow at the top, its children and theirs,
// at most 100.
//
//	family, err := client.ByRoot(ctx, "order-1042", ferricstore.ReadOptions{PartitionKey: "tenant-a"})
//
// State, TerminalOnly and Attributes keep only some of them.
func (c *Client) ByRoot(ctx context.Context, rootFlowID string, opt ReadOptions) ([]FlowRecord, error) {
	query, params, err := buildFlowLineageQuery("root_flow_id", rootFlowID, opt)
	if err != nil {
		return nil, err
	}
	return c.executeFlowRecordQuery(ctx, query, params, flowQueryReadLimit(opt.Count))
}

// ByCorrelation returns the Flows that were created with one CorrelationID, at
// most 100. Use it to follow a request through all the work it started.
//
//	flows, err := client.ByCorrelation(ctx, "req-77", ferricstore.ReadOptions{PartitionKey: "tenant-a"})
//
// State, TerminalOnly and Attributes keep only some of them.
func (c *Client) ByCorrelation(ctx context.Context, correlationID string, opt ReadOptions) ([]FlowRecord, error) {
	query, params, err := buildFlowLineageQuery("correlation_id", correlationID, opt)
	if err != nil {
		return nil, err
	}
	return c.executeFlowRecordQuery(ctx, query, params, flowQueryReadLimit(opt.Count))
}

func (c *Client) executeFlowRecordQuery(ctx context.Context, query string, params map[string]any, limit int) ([]FlowRecord, error) {
	result, err := c.FlowQuery(ctx, query, params)
	if err != nil {
		return nil, err
	}
	if result.Count != nil {
		return nil, errors.New("FLOW record convenience query returned a count result")
	}
	if len(result.Records) > limit {
		return nil, fmt.Errorf("FLOW.QUERY returned %d items, limit is %d", len(result.Records), limit)
	}
	records := make([]FlowRecord, len(result.Records))
	for index, mapping := range result.Records {
		records[index], err = recordFromMap(mapping, c.codec)
		if err != nil {
			return nil, fmt.Errorf("decode FLOW.QUERY record %d: %w", index, err)
		}
	}
	return records, nil
}

func flowQueryReadLimit(count *int) int {
	if count == nil {
		return defaultFlowResponseLimitV080
	}
	return *count
}

func appendReadOptions(args *[]any, opt ReadOptions) {
	appendIntPtr(args, "COUNT", opt.Count)
	appendOpt(args, "PARTITION", opt.PartitionKey)
	appendInt64Ptr(args, "FROM_MS", opt.FromMS)
	appendInt64Ptr(args, "TO_MS", opt.ToMS)
	appendBoolPtr(args, "REV", opt.Rev)
	appendOpt(args, "STATE", opt.State)
	appendBoolPtr(args, "TERMINAL_ONLY", opt.TerminalOnly)
	appendBoolPtr(args, "INCLUDE_COLD", opt.IncludeCold)
	appendBoolPtr(args, "CONSISTENT_PROJECTION", opt.ConsistentProjection)
	appendAttributes(args, opt.Attributes, nil, nil)
}

// Info counts the Flows of a type: "queued", "running", "completed", "failed",
// "cancelled", and "inflight" for those that are held. It is the quick look at
// a queue. States of your own are in none of these; count them with
// [Client.CountByState].
//
//	info, err := client.Info(ctx, "email", "", nil, nil)
//	if err != nil {
//		return err
//	}
//	fmt.Println(info["queued"], "waiting,", info["failed"], "failed")
//
// An empty partitionKey counts the Flows that were created without one.
// includeCold and consistentProjection may be nil: they are kept for
// compatibility, and ferricstore2 ignores them.
func (c *Client) Info(ctx context.Context, flowType, partitionKey string, includeCold, consistentProjection *bool) (map[string]any, error) {
	if err := validatePublicFlowType("flow type", flowType); err != nil {
		return nil, err
	}
	args := []any{"FLOW.INFO", flowType}
	appendOpt(&args, "PARTITION", partitionKey)
	appendBoolPtr(&args, "INCLUDE_COLD", includeCold)
	appendBoolPtr(&args, "CONSISTENT_PROJECTION", consistentProjection)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	return nativeMap(value)
}

// Stuck returns the running Flows of a type whose lease ran out at least
// olderThanMS milliseconds ago, the longest first, at most 100. If there are
// any, no worker claims this type any more, because a claim would have taken
// them.
//
//	overdue, err := client.Stuck(ctx, "video", "tenant-a", nil, ferricstore.Int64(60_000), nil)
//	if err != nil {
//		return err
//	}
//	if len(overdue) > 0 {
//		slog.Error("no worker takes the videos", "flows", len(overdue))
//	}
//
// count nil means 100, olderThanMS nil means 0, and now nil means the clock of
// this process.
func (c *Client) Stuck(ctx context.Context, flowType string, partitionKey string, count *int, olderThanMS, now *int64) ([]FlowRecord, error) {
	query, params, err := buildFlowStuckQuery(flowType, partitionKey, count, olderThanMS, now)
	if err != nil {
		return nil, err
	}
	return c.executeFlowRecordQuery(ctx, query, params, flowQueryReadLimit(count))
}

// History returns what happened to one Flow: every claim, move, retry and
// signal, the oldest first. Use it to answer "why did this order take four
// hours?", and to find the event for [Client.Rewind] or [Client.Fork].
//
// Each item is a list of the event id and a map of its fields. Every field is
// text and arrives as []byte, numbers too. A Flow that does not exist has an
// empty history.
//
//	events, err := client.History(ctx, ferricstore.HistoryOptions{ID: "order-1042", PartitionKey: "tenant-a"})
//	if err != nil {
//		return err
//	}
//	for _, event := range events {
//		pair := event.([]any)
//		fields := pair[1].(map[string]any)
//		fmt.Printf("%s %s %s\n", pair[0], fields["event"], fields["state"])
//	}
func (c *Client) History(ctx context.Context, opt HistoryOptions) ([]any, error) {
	if err := validateFlowHistory(opt); err != nil {
		return nil, err
	}
	count := opt.Count
	if count == 0 {
		count = 100
	}
	args := []any{"FLOW.HISTORY", opt.ID, "COUNT", count}
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	appendOpt(&args, "FROM_EVENT", opt.FromEvent)
	appendOpt(&args, "TO_EVENT", opt.ToEvent)
	appendInt64Ptr(&args, "FROM_MS", opt.FromMS)
	appendInt64Ptr(&args, "TO_MS", opt.ToMS)
	appendInt64Ptr(&args, "FROM_VERSION", opt.FromVersion)
	appendInt64Ptr(&args, "TO_VERSION", opt.ToVersion)
	appendBoolPtr(&args, "REV", opt.Rev)
	appendOpt(&args, "EVENT", opt.Event)
	appendOpt(&args, "WORKER", opt.Worker)
	appendBoolPtr(&args, "INCLUDE_COLD", opt.IncludeCold)
	appendBoolPtr(&args, "CONSISTENT_PROJECTION", opt.ConsistentProjection)
	appendBoolPtr(&args, "VALUES", opt.Values)
	appendInt64Ptr(&args, "PAYLOAD_MAX_BYTES", opt.PayloadMaxBytes)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	items, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("expected history array, got %T", value)
	}
	if err := validateFlowResponseLimit("FLOW.HISTORY", items, count); err != nil {
		return nil, err
	}
	return items, nil
}
