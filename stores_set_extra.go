package ferricstore

import (
	"context"
	"errors"
)

// IsMember says whether a value is in the set.
//
//	blocked, err := client.SetStore().IsMember(ctx, "blocked-users", "user-7")
func (s *SetStore) IsMember(ctx context.Context, key string, member any) (bool, error) {
	encoded, err := s.client.encode(member)
	if err != nil {
		return false, err
	}
	value, err := s.client.typedReply(ctx, "SISMEMBER", key, encoded)
	return responseBool(value, err)
}

// MIsMember answers [SetStore.IsMember] for several values, in their order.
//
//	present, err := client.SetStore().MIsMember(ctx, "blocked-users", "user-7", "user-8")
func (s *SetStore) MIsMember(ctx context.Context, key string, members ...any) ([]bool, error) {
	if len(members) == 0 {
		return nil, nil
	}
	args := make([]any, 2, len(members)+2)
	args[0], args[1] = "SMISMEMBER", key
	for _, member := range members {
		encoded, err := s.client.encode(member)
		if err != nil {
			return nil, err
		}
		args = append(args, encoded)
	}
	value, err := s.client.typedReply(ctx, args...)
	return boolArrayExact(value, err, len(members), "SMISMEMBER")
}

// Card returns the number of members, and 0 for a missing set.
//
//	votes, err := client.SetStore().Card(ctx, "voted:poll-3")
func (s *SetStore) Card(ctx context.Context, key string) (int64, error) {
	value, err := s.client.typedReply(ctx, "SCARD", key)
	return nonNegativeInt64Response("SCARD", value, err)
}

// RandMember returns members picked at random and leaves them in the set. A nil
// count returns one; a count above 0 that many different ones; a count below 0
// that many with repeats.
//
//	two := 2
//	reviewers, err := client.SetStore().RandMember(ctx, "team:billing", &two)
func (s *SetStore) RandMember(ctx context.Context, key string, count *int) ([]any, error) {
	if err := validateRandomReplacementCount("SRANDMEMBER", count); err != nil {
		return nil, err
	}
	args := []any{"SRANDMEMBER", key}
	if count != nil {
		args = append(args, *count)
	}
	value, err := s.client.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	if value == nil {
		return nil, nil
	}
	if count == nil {
		decoded, err := s.client.codec.Decode(value)
		return []any{decoded}, err
	}
	return decodeArrayWithLimit(s.client.codec, value, nil, countMagnitude(*count), "SRANDMEMBER")
}

// Pop takes members out at random and returns them, one when count is nil. An
// empty set gives an empty list.
//
//	winner, err := client.SetStore().Pop(ctx, "raffle:december", nil)
func (s *SetStore) Pop(ctx context.Context, key string, count *int) ([]any, error) {
	if count != nil && *count < 0 {
		return nil, errors.New("SPOP count must be non-negative")
	}
	args := []any{"SPOP", key}
	if count != nil {
		args = append(args, *count)
	}
	value, err := s.client.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	if value == nil {
		return nil, nil
	}
	if count == nil {
		decoded, err := s.client.codec.Decode(value)
		return []any{decoded}, err
	}
	return decodeArrayWithLimit(s.client.codec, value, nil, uint64(*count), "SPOP")
}

// Diff returns the members of the first set that are in none of the others.
//
//	notInvited, err := client.SetStore().Diff(ctx, "{event:4}:members", "{event:4}:invited")
func (s *SetStore) Diff(ctx context.Context, keys ...string) ([]any, error) {
	return s.setOp(ctx, "SDIFF", keys...)
}

// Inter returns the members that are in every set.
//
//	both, err := client.SetStore().Inter(ctx, "{tag}:go", "{tag}:queues")
func (s *SetStore) Inter(ctx context.Context, keys ...string) ([]any, error) {
	return s.setOp(ctx, "SINTER", keys...)
}

// Union returns the members of all sets together, each once.
//
//	either, err := client.SetStore().Union(ctx, "{tag}:go", "{tag}:queues")
func (s *SetStore) Union(ctx context.Context, keys ...string) ([]any, error) {
	return s.setOp(ctx, "SUNION", keys...)
}

func (s *SetStore) setOp(ctx context.Context, command string, keys ...string) ([]any, error) {
	if len(keys) == 0 {
		return nil, errors.New(command + " requires at least one key")
	}
	args := []any{command}
	for _, key := range keys {
		args = append(args, key)
	}
	value, err := s.client.typedReply(ctx, args...)
	return decodeArray(s.client.codec, value, err)
}

// DiffStore writes the result of [SetStore.Diff] into destination, replaces
// what was there, and returns its size. All keys must share a hash slot.
//
//	count, err := client.SetStore().DiffStore(ctx, "{event:4}:to-invite", "{event:4}:members", "{event:4}:invited")
func (s *SetStore) DiffStore(ctx context.Context, destination string, keys ...string) (int64, error) {
	return s.setStoreOp(ctx, "SDIFFSTORE", destination, keys...)
}

// InterStore writes the result of [SetStore.Inter] into destination and returns
// its size. All keys must share a hash slot.
//
//	count, err := client.SetStore().InterStore(ctx, "{tag}:go+queues", "{tag}:go", "{tag}:queues")
func (s *SetStore) InterStore(ctx context.Context, destination string, keys ...string) (int64, error) {
	return s.setStoreOp(ctx, "SINTERSTORE", destination, keys...)
}

// UnionStore writes the result of [SetStore.Union] into destination and returns
// its size. All keys must share a hash slot.
//
//	count, err := client.SetStore().UnionStore(ctx, "{active}:week", "{active}:monday", "{active}:tuesday")
func (s *SetStore) UnionStore(ctx context.Context, destination string, keys ...string) (int64, error) {
	return s.setStoreOp(ctx, "SUNIONSTORE", destination, keys...)
}

func (s *SetStore) setStoreOp(ctx context.Context, command, destination string, keys ...string) (int64, error) {
	if len(keys) == 0 {
		return 0, errors.New(command + " requires at least one source key")
	}
	args := []any{command, destination}
	for _, key := range keys {
		args = append(args, key)
	}
	value, err := s.client.typedReply(ctx, args...)
	return nonNegativeInt64Response(command, value, err)
}

// InterCard counts the members that are in every set, without returning them.
// It stops at limit, which is enough to ask "are there at least five?"; nil or
// 0 counts all.
//
//	five := int64(5)
//	common, err := client.SetStore().InterCard(ctx, []string{"{friends}:mira", "{friends}:tom"}, &five)
func (s *SetStore) InterCard(ctx context.Context, keys []string, limit *int64) (int64, error) {
	if len(keys) == 0 {
		return 0, errors.New("SINTERCARD requires at least one key")
	}
	if limit != nil && *limit < 0 {
		return 0, errors.New("SINTERCARD limit must be non-negative")
	}
	args := []any{"SINTERCARD", len(keys)}
	for _, key := range keys {
		args = append(args, key)
	}
	appendInt64Ptr(&args, "LIMIT", limit)
	value, err := s.client.typedReply(ctx, args...)
	count, err := nonNegativeInt64Response("SINTERCARD", value, err)
	if err != nil {
		return 0, err
	}
	if limit != nil && *limit > 0 && count > *limit {
		return 0, errors.New("SINTERCARD returned a count above LIMIT")
	}
	return count, nil
}

// Move takes a member out of one set and puts it into another in one step. It
// returns false when it was not in source. Both keys must share a hash slot.
//
//	moved, err := client.SetStore().Move(ctx, "{ticket}:open", "{ticket}:closed", "ticket-88")
func (s *SetStore) Move(ctx context.Context, source, destination string, member any) (bool, error) {
	encoded, err := s.client.encode(member)
	if err != nil {
		return false, err
	}
	value, err := s.client.typedReply(ctx, "SMOVE", source, destination, encoded)
	return responseBool(value, err)
}

// Scan starts to walk over a large set in small steps, with the arguments of
// [HashStore.Scan]. The reply holds the next cursor and then the members as
// stored bytes.
//
//	reply, err := client.SetStore().Scan(ctx, "blocked-users", 0, "", nil)
//	if err != nil {
//		return err
//	}
//	members := reply.([]any)[1].([]any)
//	fmt.Println(len(members), "in this step")
func (s *SetStore) Scan(ctx context.Context, key string, cursor int64, match string, count *int) (any, error) {
	return s.scanCursor(ctx, key, cursor, match, count)
}

// ScanCursor continues [SetStore.Scan] with the cursor of the previous step,
// until the cursor is "0".
//
//	var cursor any = "0"
//	for {
//		reply, err := client.SetStore().ScanCursor(ctx, "blocked-users", cursor, "", nil)
//		if err != nil {
//			return err
//		}
//		step := reply.([]any)
//		fmt.Println(len(step[1].([]any)))
//		cursor = step[0]
//		if string(cursor.([]byte)) == "0" {
//			break
//		}
//	}
func (s *SetStore) ScanCursor(ctx context.Context, key string, cursor any, match string, count *int) (any, error) {
	return s.scanCursor(ctx, key, cursor, match, count)
}

func (s *SetStore) scanCursor(ctx context.Context, key string, cursor any, match string, count *int) (any, error) {
	normalizedCursor, err := normalizeScanCursor(cursor, true)
	if err != nil {
		return nil, err
	}
	if err := validateScanCount(count); err != nil {
		return nil, err
	}
	args := []any{"SSCAN", key, normalizedCursor}
	if match != "" {
		args = append(args, "MATCH", match)
	}
	appendScanCount(&args, count)
	value, err := s.client.typedReply(ctx, args...)
	return decodeCollectionScan(s.client.codec, value, err, setCollectionScan, "SSCAN")
}
