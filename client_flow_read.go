package ferricstore

import (
	"context"
	"errors"
	"fmt"
)

func (c *Client) Get(ctx context.Context, id string, partitionKey string, values []string) (*FlowRecord, error) {
	if err := validateFlowGet(id, values); err != nil {
		return nil, err
	}
	args := []any{"FLOW.GET", id}
	appendOpt(&args, "PARTITION", partitionKey)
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

// List runs a bounded FQL1 FLOW.QUERY for runs of flowType in opt.PartitionKey
// (defaulting to state "queued" when opt.State is empty and opt.TerminalOnly is
// not set; ordered by updated_at_ms, limit 1..100, default 100). Rejects
// IncludeCold and ConsistentProjection.
func (c *Client) List(ctx context.Context, flowType string, opt ReadOptions) ([]FlowRecord, error) {
	query, params, err := buildFlowListQuery(flowType, opt)
	if err != nil {
		return nil, err
	}
	return c.executeFlowRecordQuery(ctx, query, params, flowQueryReadLimit(opt.Count))
}

// Search runs a bounded FQL1 FLOW.QUERY matching runs in opt.PartitionKey by
// opt.Attributes and/or opt.StateMeta (requiring at least one metadata
// predicate, plus a concrete opt.Type when opt.StateMeta is set; ordered by
// updated_at_ms, limit 1..100, default 100). Rejects IncludeCold and
// ConsistentProjection.
func (c *Client) Search(ctx context.Context, opt SearchOptions) ([]FlowRecord, error) {
	query, params, err := buildFlowSearchQuery(opt)
	if err != nil {
		return nil, err
	}
	return c.executeFlowRecordQuery(ctx, query, params, flowQueryReadLimit(opt.Count))
}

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

// Terminals runs a bounded FQL1 FLOW.QUERY listing terminal runs (completed,
// failed, or cancelled) for a concrete flowType in opt.PartitionKey (ordered by
// updated_at_ms, limit 1..100, default 100). Rejects attribute predicates,
// IncludeCold, and ConsistentProjection.
func (c *Client) Terminals(ctx context.Context, flowType string, opt ReadOptions) ([]FlowRecord, error) {
	query, params, err := buildFlowTerminalQuery(flowType, opt)
	if err != nil {
		return nil, err
	}
	return c.executeFlowRecordQuery(ctx, query, params, flowQueryReadLimit(opt.Count))
}

// Failures runs a bounded FQL1 FLOW.QUERY listing runs in state "failed" for
// flowType in opt.PartitionKey (ordered by updated_at_ms, limit 1..100, default
// 100). Rejects IncludeCold and ConsistentProjection.
func (c *Client) Failures(ctx context.Context, flowType string, opt ReadOptions) ([]FlowRecord, error) {
	query, params, err := buildFlowFailureQuery(flowType, opt)
	if err != nil {
		return nil, err
	}
	return c.executeFlowRecordQuery(ctx, query, params, flowQueryReadLimit(opt.Count))
}

// ByParent runs a bounded FQL1 FLOW.QUERY listing child runs with
// parent_flow_id = parentFlowID in opt.PartitionKey (ordered by updated_at_ms,
// limit 1..100, default 100). Rejects attribute predicates, TerminalOnly,
// IncludeCold, and ConsistentProjection.
func (c *Client) ByParent(ctx context.Context, parentFlowID string, opt ReadOptions) ([]FlowRecord, error) {
	query, params, err := buildFlowLineageQuery("parent_flow_id", parentFlowID, opt)
	if err != nil {
		return nil, err
	}
	return c.executeFlowRecordQuery(ctx, query, params, flowQueryReadLimit(opt.Count))
}

// ByRoot runs a bounded FQL1 FLOW.QUERY listing descendant runs with
// root_flow_id = rootFlowID in opt.PartitionKey (ordered by updated_at_ms,
// limit 1..100, default 100). Rejects attribute predicates, TerminalOnly,
// IncludeCold, and ConsistentProjection.
func (c *Client) ByRoot(ctx context.Context, rootFlowID string, opt ReadOptions) ([]FlowRecord, error) {
	query, params, err := buildFlowLineageQuery("root_flow_id", rootFlowID, opt)
	if err != nil {
		return nil, err
	}
	return c.executeFlowRecordQuery(ctx, query, params, flowQueryReadLimit(opt.Count))
}

// ByCorrelation runs a bounded FQL1 FLOW.QUERY listing runs with
// correlation_id = correlationID in opt.PartitionKey (ordered by updated_at_ms,
// limit 1..100, default 100). Rejects attribute predicates, TerminalOnly,
// IncludeCold, and ConsistentProjection.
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

// Stuck runs a bounded FQL1 FLOW.QUERY listing "running" runs of a concrete
// flowType in partitionKey whose lease_deadline_ms is at or before
// now - olderThanMS (ordered by lease_deadline_ms ASC, limit 1..100, default
// 100). When now is nil, samples the client process wall clock.
func (c *Client) Stuck(ctx context.Context, flowType string, partitionKey string, count *int, olderThanMS, now *int64) ([]FlowRecord, error) {
	query, params, err := buildFlowStuckQuery(flowType, partitionKey, count, olderThanMS, now)
	if err != nil {
		return nil, err
	}
	return c.executeFlowRecordQuery(ctx, query, params, flowQueryReadLimit(count))
}

// History executes FLOW.HISTORY to return durable lifecycle events for opt.ID
// (defaulting opt.Count to 100 when 0), with optional partition, event-ID,
// timestamp, version, event-kind, worker, value-hydration, and payload-size
// filters. Use History rather than the legacy FlowHistory telemetry wrapper on
// FerricStore and ferricstore2 / embedded nodes.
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
