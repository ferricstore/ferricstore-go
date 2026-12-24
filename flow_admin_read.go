package ferricstore

import "context"

// GovernanceLedgerOptions says which entries [Client.GovernanceLedger] reads.
//
//	entries, err := client.GovernanceLedger(ctx, "order-1042", ferricstore.GovernanceLedgerOptions{
//		PartitionKey: "tenant-a",
//		Rev:          ferricstore.Bool(true), // the newest first
//		Limit:        ferricstore.Int(20),
//	})
type GovernanceLedgerOptions struct {
	// PartitionKey is the partition of the Flow.
	PartitionKey string
	// Limit is the most entries to return; nil means 100, and more than 1,000
	// counts as 1,000.
	Limit *int
	// FromMS returns entries of this time or later, in milliseconds since 1970.
	FromMS *int64
	// ToMS returns entries of this time or earlier.
	ToMS *int64
	// Rev set to true lists the newest entry first.
	Rev *bool
}

// Stats counts the Flows of a type in one state, "queued" unless opt.State
// names another, or those with given attributes. The map holds "count" beside
// the "type", "state" and "attributes" that were counted.
//
//	stats, err := client.Stats(ctx, "ticket", ferricstore.ReadOptions{
//		State:      "any",
//		Attributes: map[string]any{"region": "eu"}, // the policy must index it
//	})
//	if err != nil {
//		return err
//	}
//	fmt.Println(stats["count"])
func (c *Client) Stats(ctx context.Context, flowType string, opt ReadOptions) (map[string]any, error) {
	if err := validatePublicFlowType("flow type", flowType); err != nil {
		return nil, err
	}
	if err := validateFlowReadOptions(opt); err != nil {
		return nil, err
	}
	args := []any{"FLOW.STATS", flowType}
	appendReadOptions(&args, opt)
	return mapResult(c.typedReply(ctx, args...))
}

// CountByState returns how many Flows of a type are in one state, states of
// your own included. An empty partition counts the Flows that were created
// without one.
//
//	waiting, err := client.CountByState(ctx, "order", "awaiting_payment", ferricstore.ReadOptions{
//		PartitionKey: "tenant-a",
//	})
func (c *Client) CountByState(ctx context.Context, flowType, state string, opt ReadOptions) (int64, error) {
	if err := validateRequiredText("state", state); err != nil {
		return 0, err
	}
	opt.State = state
	opt.Count = nil

	stats, err := c.Stats(ctx, flowType, opt)
	if err != nil {
		return 0, err
	}
	return statsCount(stats)
}

// Attributes lists the indexed attributes of a type with how many Flows have
// each, as maps with "name" and "count", the most used first. Use it to fill
// the filter menu of a dashboard. It looks at the state "queued" unless
// opt.State says otherwise.
//
//	names, err := client.Attributes(ctx, "ticket", ferricstore.ReadOptions{State: "any"})
//	if err != nil {
//		return err
//	}
//	for _, name := range names {
//		fmt.Printf("%s: %d\n", name["name"], name["count"])
//	}
func (c *Client) Attributes(ctx context.Context, flowType string, opt ReadOptions) ([]map[string]any, error) {
	if err := validatePublicFlowType("flow type", flowType); err != nil {
		return nil, err
	}
	if err := validateFlowReadOptions(opt); err != nil {
		return nil, err
	}
	args := []any{"FLOW.ATTRIBUTES", flowType}
	appendReadOptions(&args, opt)
	value, err := c.typedReply(ctx, args...)
	return mapListWithLimit("FLOW.ATTRIBUTES", opt.Count, defaultFlowResponseLimitV080, 0, value, err)
}

// AttributeValues lists the values of one indexed attribute with how many Flows
// have each, as maps with "value" and "count", such as the tickets of each
// region.
//
//	regions, err := client.AttributeValues(ctx, "ticket", "region", ferricstore.ReadOptions{State: "any"})
//	if err != nil {
//		return err
//	}
//	for _, region := range regions {
//		fmt.Printf("%s: %d\n", region["value"], region["count"])
//	}
func (c *Client) AttributeValues(ctx context.Context, flowType, attribute string, opt ReadOptions) ([]map[string]any, error) {
	if err := validatePublicFlowType("flow type", flowType); err != nil {
		return nil, err
	}
	if err := validateRequiredText("attribute", attribute); err != nil {
		return nil, err
	}
	if err := validateFlowReadOptions(opt); err != nil {
		return nil, err
	}
	args := []any{"FLOW.ATTRIBUTE_VALUES", flowType, attribute}
	appendReadOptions(&args, opt)
	value, err := c.typedReply(ctx, args...)
	return mapListWithLimit("FLOW.ATTRIBUTE_VALUES", opt.Count, defaultFlowResponseLimitV080, 0, value, err)
}

// GovernanceLedger returns what the rules decided for one Flow: effects
// reserved, confirmed and refused, with the time and the reason of each. Use it
// when somebody asks why a payment was made, or was not.
//
//	entries, err := client.GovernanceLedger(ctx, "order-1042", ferricstore.GovernanceLedgerOptions{
//		PartitionKey: "tenant-a",
//	})
//	if err != nil {
//		return err
//	}
//	for _, entry := range entries {
//		fmt.Printf("%d %s %s\n", entry["at_ms"], entry["kind"], entry["effect_key"])
//	}
func (c *Client) GovernanceLedger(ctx context.Context, id string, opt GovernanceLedgerOptions) ([]map[string]any, error) {
	if err := validateGovernanceLedger(id, opt); err != nil {
		return nil, err
	}
	args := []any{"FLOW.GOVERNANCE.LEDGER", id}
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	appendIntPtr(&args, "LIMIT", opt.Limit)
	appendInt64Ptr(&args, "FROM_MS", opt.FromMS)
	appendInt64Ptr(&args, "TO_MS", opt.ToMS)
	appendBoolPtr(&args, "REV", opt.Rev)
	value, err := c.typedReply(ctx, args...)
	return mapListWithLimit(
		"FLOW.GOVERNANCE.LEDGER", opt.Limit,
		defaultFlowResponseLimitV080, maxClampedFlowListItemsV080,
		value, err,
	)
}
