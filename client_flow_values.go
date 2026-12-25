package ferricstore

import (
	"context"
	"fmt"
)

// ValuePut stores a value for Flows and returns a map with its "ref". Without
// an owner it is a shared value: store a large input once, and let a thousand
// Flows refer to it. With OwnerFlowID and Name it is a named value of that
// Flow.
//
//	stored, err := client.ValuePut(ctx, "books 10, pens 2", ferricstore.ValuePutOptions{PartitionKey: "shop"})
//	if err != nil {
//		return err
//	}
//	ref := string(stored.(map[string]any)["ref"].([]byte))
//	_, err = client.CreateMany(ctx, ferricstore.CreateManyOptions{
//		Type: "reprice", PartitionKey: "shop",
//		ValueRefs: map[string]string{"prices": ref}, // stored once for both
//		Items:     []ferricstore.CreateItem{{ID: "store-1"}, {ID: "store-2"}},
//	})
func (c *Client) ValuePut(ctx context.Context, value any, opt ValuePutOptions) (any, error) {
	if err := validateValuePutOptions(opt); err != nil {
		return nil, err
	}
	encoded, err := c.encode(value)
	if err != nil {
		return nil, err
	}
	args := []any{"FLOW.VALUE.PUT", encoded}
	appendTime(&args, "NOW", opt.NowMS)
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	appendOpt(&args, "OWNER_FLOW_ID", opt.OwnerFlowID)
	appendOpt(&args, "NAME", opt.Name)
	appendBoolPtr(&args, "OVERRIDE", opt.Override)
	appendInt64Ptr(&args, "TTL", opt.TTLMS)
	return c.typedReply(ctx, args...)
}

// PutValue stores a named value of a Flow: [Client.ValuePut] with the name as
// an argument. opt.OwnerFlowID is needed. A different value under a name that
// is set is refused unless Override is true.
//
//	_, err := client.PutValue(ctx, "address", "12 Elm St", ferricstore.ValuePutOptions{
//		OwnerFlowID: "order-1042", PartitionKey: "tenant-a",
//	})
func (c *Client) PutValue(ctx context.Context, name string, value any, opt ValuePutOptions) (any, error) {
	if err := validateFlowMutationText("flow value name", name); err != nil {
		return nil, err
	}
	opt.Name = name
	return c.ValuePut(ctx, value, opt)
}

// wholeValueBytes is the limit of a read without a limit: ferricstore2 answers only
// the size of a value over 64 KiB when no limit is sent. No server stores 1 GiB.
const wholeValueBytes = 1 << 30

// leftOut tells whether the server answered the size of a value and not the value.
func leftOut(item any) bool {
	description, ok := item.(map[string]any)
	return ok && description["value_omitted"] == true
}

// ValueMGet reads stored values by their references, in the order asked. The
// references come from [Client.ValuePut], from FlowRecord.PayloadRef and
// ValueRefs, and from "result_ref" and "error_ref" in FlowRecord.Raw.
//
// A reference that is gone gives nil. Every value comes whole when maxBytes is
// nil. A value over maxBytes gives a map with "value_size" and "value_omitted"
// instead.
//
//	values, err := client.ValueMGet(ctx, []string{record.PayloadRef}, nil)
//	if err != nil {
//		return err
//	}
//	fmt.Println(values[0])
func (c *Client) ValueMGet(ctx context.Context, refs []string, maxBytes *int64) ([]any, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	if err := validateValueMGet(refs, maxBytes); err != nil {
		return nil, err
	}
	args := make([]any, 1, len(refs)+3)
	args[0] = "FLOW.VALUE.MGET"
	for _, ref := range refs {
		args = append(args, ref)
	}
	limit := int64(wholeValueBytes)
	if maxBytes != nil {
		limit = *maxBytes
	}
	args = append(args, "MAX_BYTES", limit)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	items, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("expected value array, got %T", value)
	}
	if len(items) != len(refs) {
		return nil, fmt.Errorf("FLOW.VALUE.MGET returned %d values, expected %d", len(items), len(refs))
	}
	out := make([]any, 0, len(items))
	for _, item := range items {
		if leftOut(item) {
			out = append(out, item)
			continue
		}
		decoded, err := decodeValue(c.codec, item)
		if err != nil {
			return nil, err
		}
		out = append(out, decoded)
	}
	return out, nil
}
