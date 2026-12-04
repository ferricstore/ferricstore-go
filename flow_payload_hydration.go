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
	var limit *int64
	if largest > 0 {
		limit = &largest
	}
	values, err := c.ValueMGet(ctx, refs, limit)
	if err != nil {
		return fmt.Errorf("read omitted payloads: %w", err)
	}
	for position, index := range omitted {
		if values[position] != nil {
			records[index].Payload = values[position]
		}
	}
	return nil
}
