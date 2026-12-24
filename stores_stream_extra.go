package ferricstore

import "context"

// Len returns the number of entries, and 0 for a missing stream.
//
//	length, err := client.Stream().Len(ctx, "events:orders")
func (s *StreamStore) Len(ctx context.Context, key string) (int64, error) {
	value, err := s.client.typedReply(ctx, "XLEN", key)
	return nonNegativeInt64Response("XLEN", value, err)
}

// RevRange is [StreamStore.Range] with the newest entry first. Note the order:
// end comes before start.
//
//	one := 1
//	latest, err := client.Stream().RevRange(ctx, "events:orders", "+", "-", &one)
func (s *StreamStore) RevRange(ctx context.Context, key, end, start string, count *int) (any, error) {
	if err := validateNonNegativeCount("XREVRANGE", count); err != nil {
		return nil, err
	}
	args := []any{"XREVRANGE", key, end, start}
	appendIntPtr(&args, "COUNT", count)
	value, err := s.client.typedReply(ctx, args...)
	return decodeStreamEntriesLimitedOrder(s.client.codec, value, err, count, streamResponseDescending)
}

// StreamReadOptions says from which streams [StreamStore.Read] reads, and
// whether it waits.
//
//	hundred, fiveSeconds := 100, int64(5_000)
//	reply, err := client.Stream().Read(ctx, ferricstore.StreamReadOptions{
//		Streams: []ferricstore.StreamRef{{Key: "events:orders", ID: "$"}}, // only new entries
//		Count:   &hundred,
//		BlockMS: &fiveSeconds,
//	})
type StreamReadOptions struct {
	// Count is the most entries to return from each stream; nil returns all
	// there are.
	Count *int
	// BlockMS waits this many milliseconds for an entry when there is none; 0
	// waits without end, and nil does not wait.
	BlockMS *int64
	// Streams names the streams and the position in each. At least one is
	// required.
	Streams []StreamRef
}

// StreamRef is a stream and the position to read after.
type StreamRef struct {
	// Key is the key of the stream.
	Key string
	// ID is the last ID you have seen: entries after it are returned. "0"
	// starts at the beginning and "$" at the end. In a consumer group, ">"
	// means entries nobody in the group has received.
	ID string
}

// Read returns the entries after a position in one or more streams. Remember
// the last ID and pass it next time. The reply is a list of [stream, entries],
// with the entries as in [StreamStore.Range]. When nothing came it is an empty
// list, or nil after waiting.
//
//	last := "0"
//	reply, err := client.Stream().Read(ctx, ferricstore.StreamReadOptions{
//		Streams: []ferricstore.StreamRef{{Key: "events:orders", ID: last}},
//	})
//	if err != nil {
//		return err
//	}
//	if streams, _ := reply.([]any); len(streams) == 1 {
//		for _, item := range streams[0].([]any)[1].([]any) {
//			entry := item.([]any)
//			last = string(entry[0].([]byte))
//		}
//	}
func (s *StreamStore) Read(ctx context.Context, opt StreamReadOptions) (any, error) {
	if err := validateStreamRead("XREAD", opt.Count, opt.BlockMS, opt.Streams); err != nil {
		return nil, err
	}
	args := []any{"XREAD"}
	appendIntPtr(&args, "COUNT", opt.Count)
	appendInt64Ptr(&args, "BLOCK", opt.BlockMS)
	args = append(args, "STREAMS")
	for _, stream := range opt.Streams {
		args = append(args, stream.Key)
	}
	for _, stream := range opt.Streams {
		args = append(args, stream.ID)
	}
	value, err := s.client.typedReply(ctx, args...)
	return decodeStreamReadExpected(s.client.codec, value, err, opt.Streams, opt.Count)
}

// Trim removes old entries and returns how many. threshold is a number of
// entries to keep, or an ID below which to remove. limit must be nil, because
// the server does not support it. [StreamStore.TrimWithOptions] is clearer in
// new code.
//
//	removed, err := client.Stream().Trim(ctx, "events:orders", false, "10000", nil)
func (s *StreamStore) Trim(ctx context.Context, key string, approximate bool, threshold string, limit *int) (int64, error) {
	if err := validateStreamTrim(threshold, limit); err != nil {
		return 0, err
	}
	args := []any{"XTRIM", key, "MAXLEN"}
	if approximate {
		args = append(args, "~")
	}
	args = append(args, threshold)
	appendIntPtr(&args, "LIMIT", limit)
	value, err := s.client.typedReply(ctx, args...)
	return nonNegativeInt64Response("XTRIM", value, err)
}

// Del removes single entries by ID and returns how many existed, for example to
// erase personal data.
//
//	id, err := client.Stream().Add(ctx, "events:orders", "", map[string]any{"order": "1001"})
//	if err != nil {
//		return err
//	}
//	removed, err := client.Stream().Del(ctx, "events:orders", id)
func (s *StreamStore) Del(ctx context.Context, key string, ids ...string) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	args := make([]any, 2, len(ids)+2)
	args[0], args[1] = "XDEL", key
	for _, id := range ids {
		args = append(args, id)
	}
	value, err := s.client.typedReply(ctx, args...)
	return boundedCountResponse("XDEL", len(ids), value, err)
}

// Info describes a stream as a list of name and value: its length, its first
// and last entry, and its groups. The entries are stored bytes, without the
// codec. A missing stream is an error.
//
//	if _, err := client.Stream().Add(ctx, "events:orders", "", map[string]any{"order": "1001"}); err != nil {
//		return err
//	}
//	info, err := client.Stream().Info(ctx, "events:orders")
func (s *StreamStore) Info(ctx context.Context, key string) (any, error) {
	value, err := s.client.typedReply(ctx, "XINFO", "STREAM", key)
	return validateStreamInfo(value, err)
}

// GroupCreate creates a consumer group, in which every entry goes to only one
// of the consumers. id is where the group starts: "0" for all entries and "$"
// for new ones. mkStream creates the stream when it is missing; without it that
// is an error.
//
//	err := client.Stream().GroupCreate(ctx, "events:orders", "mailers", "0", true)
//	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
//		return err // BUSYGROUP only says that the group exists
//	}
func (s *StreamStore) GroupCreate(ctx context.Context, key, group, id string, mkStream bool) error {
	args := []any{"XGROUP", "CREATE", key, group, id}
	if mkStream {
		args = append(args, "MKSTREAM")
	}
	return s.client.typedStatus(ctx, args...)
}

// StreamReadGroupOptions says for which consumer [StreamStore.ReadGroup] reads.
// Group, Consumer and Streams are required.
//
//	ten, fiveSeconds := 10, int64(5_000)
//	options := ferricstore.StreamReadGroupOptions{
//		Group:    "mailers",
//		Consumer: "mailer-1",
//		Streams:  []ferricstore.StreamRef{{Key: "events:orders", ID: ">"}},
//		Count:    &ten,
//		BlockMS:  &fiveSeconds,
//	}
//	_ = options
type StreamReadGroupOptions struct {
	// Group is the group made with [StreamStore.GroupCreate].
	Group string
	// Consumer is the name of this process in the group. Use the same name
	// after a restart to find its own unfinished entries.
	Consumer string
	// Count is the most entries to return from each stream; nil returns all
	// there are.
	Count *int
	// BlockMS waits this many milliseconds for an entry when there is none; 0
	// waits without end, and nil does not wait.
	BlockMS *int64
	// Streams names the streams to read. The ID ">" asks for new entries, and
	// "0" for those this consumer received and did not acknowledge.
	Streams []StreamRef
}

// ReadGroup gives this consumer entries that no other consumer of the group
// has, in the form of [StreamStore.Read]. Each stays pending until
// [StreamStore.Ack]. Read with the ID "0" after a restart to finish what was
// pending.
//
//	if err := client.Stream().GroupCreate(ctx, "events:orders", "mailers", "0", true); err != nil {
//		return err
//	}
//	_, _ = client.Stream().Add(ctx, "events:orders", "", map[string]any{"order": "1001"})
//	reply, err := client.Stream().ReadGroup(ctx, ferricstore.StreamReadGroupOptions{
//		Group: "mailers", Consumer: "mailer-1",
//		Streams: []ferricstore.StreamRef{{Key: "events:orders", ID: ">"}},
//	})
//	if err != nil {
//		return err
//	}
//	streams, _ := reply.([]any)
//	if len(streams) == 0 {
//		return nil // nothing new
//	}
//	for _, item := range streams[0].([]any)[1].([]any) {
//		entry := item.([]any)
//		fmt.Printf("send mail for %s\n", entry[2])
//		if _, err := client.Stream().Ack(ctx, "events:orders", "mailers", string(entry[0].([]byte))); err != nil {
//			return err
//		}
//	}
func (s *StreamStore) ReadGroup(ctx context.Context, opt StreamReadGroupOptions) (any, error) {
	if err := validateStreamRead("XREADGROUP", opt.Count, opt.BlockMS, opt.Streams); err != nil {
		return nil, err
	}
	args := []any{"XREADGROUP", "GROUP", opt.Group, opt.Consumer}
	appendIntPtr(&args, "COUNT", opt.Count)
	appendInt64Ptr(&args, "BLOCK", opt.BlockMS)
	args = append(args, "STREAMS")
	for _, stream := range opt.Streams {
		args = append(args, stream.Key)
	}
	for _, stream := range opt.Streams {
		args = append(args, stream.ID)
	}
	value, err := s.client.typedReply(ctx, args...)
	return decodeStreamReadExpected(s.client.codec, value, err, opt.Streams, opt.Count)
}

// Ack marks entries as handled by the group and returns how many were pending.
// Call it after the work is done, never before.
//
//	acknowledged, err := client.Stream().Ack(ctx, "events:orders", "mailers", "1798149600000-0")
func (s *StreamStore) Ack(ctx context.Context, key, group string, ids ...string) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	args := make([]any, 3, len(ids)+3)
	args[0], args[1], args[2] = "XACK", key, group
	for _, id := range ids {
		args = append(args, id)
	}
	value, err := s.client.typedReply(ctx, args...)
	return boundedCountResponse("XACK", len(ids), value, err)
}
