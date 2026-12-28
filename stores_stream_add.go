package ferricstore

import (
	"context"
	"errors"
	"fmt"
)

// StreamStore is an append-only log: producers add entries with fields, and
// each consumer reads them in order at its own pace. Entries stay until you
// trim them, so a consumer that was away can catch up, which pub/sub cannot do.
// Get it from [Client.Stream].
//
//	events := client.Stream()
//	id, err := events.Add(ctx, "events:orders", "", map[string]any{"order": "1001", "type": "paid"})
//	if err != nil {
//		return err
//	}
//	fmt.Println("stored as", id) // 1798149600000-0
//
// Consumer groups share the entries of a stream between processes, and an entry
// stays pending until it is acknowledged. A group has no retries with a delay,
// no deadlines and no states; when you need those, use a [Queue].
//
// Field values go through the codec of the client; IDs and field names do not.
// Legacy command, kept for compatibility: ferricstore2 does not support it.
type StreamStore struct{ client *Client }

// StreamAddOptions limits the length of a stream while adding to it. MaxLen and
// MinID exclude each other.
//
//	newest := int64(10_000)
//	_, err := client.Stream().AddWithOptions(ctx, "events:orders", "", map[string]any{"order": "1001"},
//		ferricstore.StreamAddOptions{MaxLen: &newest})
type StreamAddOptions struct {
	// NoMkStream does not create a missing stream; the call then returns "" and
	// adds nothing.
	NoMkStream bool
	// MaxLen keeps only this many entries, the newest ones.
	MaxLen *int64
	// MinID removes the entries with a smaller ID. An ID starts with a time in
	// milliseconds, so this removes entries older than a time.
	MinID string
	// Approximate allows the server to keep some more entries. Today the server
	// trims exactly either way.
	Approximate bool
}

// Add appends an entry and returns its ID. Pass "" as id to let the server
// choose one that is larger than all before; your own ID must be larger too.
// The stream is created when needed. It grows without end unless you trim it,
// for example with [StreamStore.AddWithOptions].
//
//	id, err := client.Stream().Add(ctx, "events:orders", "", map[string]any{
//		"order": "1001",
//		"type":  "paid",
//	})
func (s *StreamStore) Add(ctx context.Context, key, id string, fields map[string]any) (string, error) {
	return s.AddWithOptions(ctx, key, id, fields, StreamAddOptions{})
}

// AddWithOptions is [StreamStore.Add] that also trims the stream, or does
// nothing when the stream does not exist.
//
//	weekAgo := strconv.FormatInt(time.Now().Add(-7*24*time.Hour).UnixMilli(), 10)
//	id, err := client.Stream().AddWithOptions(ctx, "events:orders", "",
//		map[string]any{"order": "1001", "type": "paid"},
//		ferricstore.StreamAddOptions{MinID: weekAgo})
func (s *StreamStore) AddWithOptions(
	ctx context.Context,
	key, id string,
	fields map[string]any,
	opt StreamAddOptions,
) (string, error) {
	if err := validateStreamAdd(fields, opt); err != nil {
		return "", err
	}
	if id == "" {
		id = "*"
	}
	args := []any{"XADD", key}
	if opt.NoMkStream {
		args = append(args, "NOMKSTREAM")
	}
	if opt.MaxLen != nil {
		args = append(args, "MAXLEN")
		if opt.Approximate {
			args = append(args, "~")
		}
		args = append(args, *opt.MaxLen)
	}
	if opt.MinID != "" {
		args = append(args, "MINID")
		if opt.Approximate {
			args = append(args, "~")
		}
		args = append(args, opt.MinID)
	}
	args = append(args, id)
	for _, field := range mapKeysForCodec(fields, s.client.codec) {
		encoded, err := s.client.encode(fields[field])
		if err != nil {
			return "", err
		}
		args = append(args, field, encoded)
	}
	response, err := s.client.typedReply(ctx, args...)
	if err != nil {
		return "", err
	}
	if response == nil && opt.NoMkStream {
		return "", nil
	}
	return streamIDStringResponse("XADD", response, nil)
}

func validateStreamAdd(fields map[string]any, opt StreamAddOptions) error {
	if len(fields) == 0 {
		return errors.New("XADD requires at least one field/value pair")
	}
	if opt.MaxLen != nil && opt.MinID != "" {
		return errors.New("XADD accepts exactly one of MAXLEN or MINID")
	}
	if opt.Approximate && opt.MaxLen == nil && opt.MinID == "" {
		return errors.New("XADD approximate trimming requires MAXLEN or MINID")
	}
	if opt.MaxLen != nil && *opt.MaxLen < 0 {
		return errors.New("XADD MAXLEN must be non-negative")
	}
	if opt.MinID != "" {
		if !validStreamIDOrPartialText(opt.MinID) {
			return fmt.Errorf("XADD MINID has invalid stream ID %q", opt.MinID)
		}
	}
	return nil
}

// Range returns the entries from start to stop, oldest first, both included.
// "-" is the first ID and "+" the last; count limits the number, and nil
// returns all. Each entry is a list: the ID, then field, value, field, value.
//
//	ten := 10
//	entries, err := client.Stream().Range(ctx, "events:orders", "-", "+", &ten)
//	if err != nil {
//		return err
//	}
//	for _, item := range entries.([]any) {
//		entry := item.([]any)
//		fmt.Printf("%s: %s\n", entry[0], entry[1:])
//	}
func (s *StreamStore) Range(ctx context.Context, key, start, stop string, count *int) (any, error) {
	if err := validateNonNegativeCount("XRANGE", count); err != nil {
		return nil, err
	}
	args := []any{"XRANGE", key, start, stop}
	appendIntPtr(&args, "COUNT", count)
	value, err := s.client.typedReply(ctx, args...)
	return decodeStreamEntriesLimited(s.client.codec, value, err, count)
}
