package ferricstore

import (
	"context"
	"fmt"
)

// payloadRead is where a record's payload is, its size, and whether the read
// left it out.
type payloadRead struct {
	ref     string
	size    int64
	omitted bool
}

func payloadReference(m map[string]any) (payloadRead, error) {
	ref, err := optionalResponseStringField(m, "payload_ref", "flow record")
	if err != nil {
		return payloadRead{}, err
	}
	size, err := optionalResponseInt64(m, "payload_size")
	if err != nil {
		return payloadRead{}, err
	}
	omitted, err := responseFlag(m["payload_omitted"])
	if err != nil {
		return payloadRead{}, err
	}
	return payloadRead{ref: ref, size: size, omitted: omitted}, nil
}

func responseFlag(value any) (bool, error) {
	switch flag := value.(type) {
	case nil:
		return false, nil
	case bool:
		return flag, nil
	case int64:
		return flag != 0, nil
	case int:
		return flag != 0, nil
	case string:
		return flag == "true", nil
	case []byte:
		return string(flag) == "true", nil
	default:
		return false, fmt.Errorf("decode flow payload_omitted: unexpected %T", value)
	}
}

// hydrateOmittedPayloads fills the payloads a claim left out because they
// exceed the inline limit (64 KiB), reading them by reference in one
// FLOW.VALUE.MGET with MAX_BYTES at the largest size: a server may otherwise
// apply its inline limit there too. A claim that declined payloads or capped
// them with PayloadMaxBytes keeps the omission.
func (c *Client) hydrateOmittedPayloads(ctx context.Context, records []FlowRecord, payload *bool, maxBytes *int64) error {
	if (payload != nil && !*payload) || maxBytes != nil {
		return nil
	}
	var omitted []int
	var refs []string
	var largest int64
	for index := range records {
		record := &records[index]
		if !record.PayloadOmitted || record.PayloadRef == "" || record.Payload != nil {
			continue
		}
		omitted = append(omitted, index)
		refs = append(refs, record.PayloadRef)
		largest = max(largest, record.PayloadSize)
	}
	if len(refs) == 0 {
		return nil
	}
	values, err := c.ValueMGet(ctx, refs, positiveInt64(largest))
	if err != nil {
		return fmt.Errorf("read omitted payloads: %w", err)
	}
	for position, index := range omitted {
		if values[position] == nil || leftOut(values[position]) {
			continue
		}
		records[index].Payload = values[position]
		records[index].PayloadOmitted = false
	}
	return nil
}

// GetWithPayload is [Client.Get] that also brings the payload, and the result or
// the error of a Flow that has ended, however large they are. Use it to show
// what a finished Flow made; to look only at the state, Get reads less.
//
//	order, err := client.GetWithPayload(ctx, "order-1042", "tenant-a", nil)
//	if err != nil || order == nil {
//		return err
//	}
//	switch order.State {
//	case "completed":
//		fmt.Println(order.Payload, "became", order.Result)
//	case "failed":
//		fmt.Println(order.Payload, "failed with", order.Error)
//	}
func (c *Client) GetWithPayload(ctx context.Context, id string, partitionKey string, values []string) (*FlowRecord, error) {
	record, err := c.get(ctx, id, partitionKey, values, true)
	if err != nil || record == nil {
		return nil, err
	}
	type omittedTarget struct {
		name  string
		value *any
	}
	var targets []omittedTarget
	var refs []string
	var largest int64
	for _, stored := range []omittedTarget{
		{name: "payload", value: &record.Payload},
		{name: "result", value: &record.Result},
		{name: "error", value: &record.Error},
	} {
		omitted, err := responseFlag(record.Raw[stored.name+"_omitted"])
		if err != nil {
			return nil, err
		}
		ref := asString(record.Raw[stored.name+"_ref"])
		if !omitted || ref == "" {
			continue
		}
		size, err := optionalResponseInt64(record.Raw, stored.name+"_size")
		if err != nil {
			return nil, err
		}
		refs, targets, largest = append(refs, ref), append(targets, stored), max(largest, size)
	}
	if len(refs) == 0 {
		return record, nil
	}
	read, err := c.ValueMGet(ctx, refs, positiveInt64(largest))
	if err != nil {
		return nil, fmt.Errorf("read omitted values: %w", err)
	}
	for index, value := range read {
		if value == nil || leftOut(value) {
			continue
		}
		*targets[index].value = value
		switch targets[index].name {
		case "payload":
			record.PayloadOmitted = false
		case "error":
			reason, err := flowFailureReason(record.Error)
			if err != nil {
				return nil, err
			}
			record.FailureReason = reason
		}
	}
	return record, nil
}

func positiveInt64(value int64) *int64 {
	if value <= 0 {
		return nil
	}
	return &value
}
