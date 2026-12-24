package ferricstore

import (
	"context"
	"errors"
	"strings"
)

// Len returns the number of values, and 0 for a missing list.
//
//	waiting, err := client.ListStore().Len(ctx, "to-print")
func (s *ListStore) Len(ctx context.Context, key string) (int64, error) {
	value, err := s.client.typedReply(ctx, "LLEN", key)
	return nonNegativeInt64Response("LLEN", value, err)
}

// Index returns the value at one position, or nil when there is none. -1 is the
// last value.
//
//	newest, err := client.ListStore().Index(ctx, "edits:doc-3", -1)
func (s *ListStore) Index(ctx context.Context, key string, index int64) (any, error) {
	value, err := s.client.typedReply(ctx, "LINDEX", key, index)
	if err != nil || value == nil {
		return value, err
	}
	return s.client.codec.Decode(value)
}

// Set replaces the value at one position. A position outside the list, or a
// missing list, is an error.
//
//	_, _ = client.ListStore().RPush(ctx, "route:truck-2", "Depot", "Market 4")
//	err := client.ListStore().Set(ctx, "route:truck-2", 1, "Market 5")
func (s *ListStore) Set(ctx context.Context, key string, index int64, value any) error {
	encoded, err := s.client.encode(value)
	if err != nil {
		return err
	}
	return s.client.typedStatus(ctx, "LSET", key, index, encoded)
}

// Rem removes values equal to value and returns how many it removed. A count
// above 0 limits it to the first matches, a count below 0 to the last ones, and
// 0 removes all.
//
//	removed, err := client.ListStore().Rem(ctx, "to-print", 0, "label-1")
func (s *ListStore) Rem(ctx context.Context, key string, count int64, value any) (int64, error) {
	encoded, err := s.client.encode(value)
	if err != nil {
		return 0, err
	}
	response, err := s.client.typedReply(ctx, "LREM", key, count, encoded)
	return nonNegativeInt64Response("LREM", response, err)
}

// Trim keeps only the values from start to stop and removes the rest. Call it
// after a push to keep a list short.
//
//	err := client.ListStore().Trim(ctx, "chat:5", 0, 99) // the first hundred
func (s *ListStore) Trim(ctx context.Context, key string, start, stop int64) error {
	return s.client.typedStatus(ctx, "LTRIM", key, start, stop)
}

// Pos finds where a value is. Without count it returns one position, or nil
// when there is none; with count it returns a list, and a count of 0 means all
// matches. rank starts at the nth match, and below 0 searches from the end; it
// must not be 0. maxLen looks at only that many values.
//
//	place, err := client.ListStore().Pos(ctx, "waiting-room", "user-7", nil, nil, nil)
//	if err != nil {
//		return err
//	}
//	if place != nil {
//		fmt.Println(place.(int64), "people before you")
//	}
func (s *ListStore) Pos(ctx context.Context, key string, value any, rank, count, maxLen *int64) (any, error) {
	if rank != nil && *rank == 0 {
		return nil, errors.New("LPOS rank must not be zero")
	}
	if count != nil && *count < 0 {
		return nil, errors.New("LPOS count must be non-negative")
	}
	if maxLen != nil && *maxLen < 0 {
		return nil, errors.New("LPOS maxlen must be non-negative")
	}
	encoded, err := s.client.encode(value)
	if err != nil {
		return nil, err
	}
	args := []any{"LPOS", key, encoded}
	appendInt64Ptr(&args, "RANK", rank)
	appendInt64Ptr(&args, "COUNT", count)
	appendInt64Ptr(&args, "MAXLEN", maxLen)
	response, err := s.client.typedReply(ctx, args...)
	return listPositionResponse(response, err, rank, count)
}

// Insert puts a value before or after the first value equal to pivot, and
// returns the new length. When pivot is not in the list it returns -1; a
// missing list gives 0.
//
//	_, _ = client.ListStore().RPush(ctx, "route:truck-2", "Depot", "Harbour")
//	length, err := client.ListStore().Insert(ctx, "route:truck-2", true, "Harbour", "Market 5")
func (s *ListStore) Insert(ctx context.Context, key string, before bool, pivot, value any) (int64, error) {
	encodedPivot, err := s.client.encode(pivot)
	if err != nil {
		return 0, err
	}
	encodedValue, err := s.client.encode(value)
	if err != nil {
		return 0, err
	}
	where := "AFTER"
	if before {
		where = "BEFORE"
	}
	response, err := s.client.typedReply(ctx, "LINSERT", key, where, encodedPivot, encodedValue)
	length, err := responseInt64(response, err)
	if err != nil {
		return 0, err
	}
	if length < -1 {
		return 0, errors.New("LINSERT returned an invalid negative length")
	}
	return length, nil
}

// Move takes a value from one end of source and adds it to one end of
// destination in one step, and returns it. The ends are "LEFT" and "RIGHT". An
// empty source gives nil. Both keys must share a hash slot.
//
//	label, err := client.ListStore().Move(ctx, "{print}:waiting", "{print}:running", "LEFT", "RIGHT")
func (s *ListStore) Move(ctx context.Context, source, destination, whereFrom, whereTo string) (any, error) {
	if !validListDirection(whereFrom) || !validListDirection(whereTo) {
		return nil, errors.New("LMOVE directions must be LEFT or RIGHT")
	}
	value, err := s.client.typedReply(ctx, "LMOVE", source, destination, whereFrom, whereTo)
	if err != nil || value == nil {
		return value, err
	}
	return s.client.codec.Decode(value)
}

// RPopLPush moves the last value of source to the front of destination, like
// [ListStore.Move] with "RIGHT" and "LEFT".
//
//	label, err := client.ListStore().RPopLPush(ctx, "{print}:waiting", "{print}:running")
func (s *ListStore) RPopLPush(ctx context.Context, source, destination string) (any, error) {
	value, err := s.client.typedReply(ctx, "RPOPLPUSH", source, destination)
	if err != nil || value == nil {
		return value, err
	}
	return s.client.codec.Decode(value)
}

// LPushX is [ListStore.LPush] that does nothing and returns 0 when the list
// does not exist.
//
//	length, err := client.ListStore().LPushX(ctx, "chat:5", "only when somebody has opened this chat")
func (s *ListStore) LPushX(ctx context.Context, key string, values ...any) (int64, error) {
	return s.push(ctx, "LPUSHX", key, values...)
}

// RPushX is [ListStore.RPush] that does nothing and returns 0 when the list
// does not exist.
//
//	length, err := client.ListStore().RPushX(ctx, "to-print", "label-3")
func (s *ListStore) RPushX(ctx context.Context, key string, values ...any) (int64, error) {
	return s.push(ctx, "RPUSHX", key, values...)
}

// BLPop takes the first value of the first list that has one, and waits up to
// timeoutSeconds for a value to arrive; 0 waits without end. It returns [key,
// value], or nil when the time is up.
//
//	reply, err := client.ListStore().BLPop(ctx, 1, "print:urgent", "print:normal")
//	if err != nil {
//		return err
//	}
//	if reply != nil {
//		pair := reply.([]any)
//		fmt.Printf("%s from %s\n", pair[1], pair[0])
//	}
//
// The timeout of the client is extended by the waiting time.
func (s *ListStore) BLPop(ctx context.Context, timeoutSeconds int64, keys ...string) (any, error) {
	if len(keys) == 0 {
		return nil, errors.New("BLPOP requires at least one key")
	}
	if err := validateBlockingTimeoutSeconds("BLPOP", timeoutSeconds); err != nil {
		return nil, err
	}
	args := []any{"BLPOP"}
	for _, key := range keys {
		args = append(args, key)
	}
	args = append(args, timeoutSeconds)
	value, err := s.client.typedReply(ctx, args...)
	return decodeBlockingListPop(s.client.codec, value, err, "BLPOP", keys)
}

// BRPop is [ListStore.BLPop] that takes the last value instead of the first.
//
//	reply, err := client.ListStore().BRPop(ctx, 1, "print:urgent", "print:normal")
func (s *ListStore) BRPop(ctx context.Context, timeoutSeconds int64, keys ...string) (any, error) {
	if len(keys) == 0 {
		return nil, errors.New("BRPOP requires at least one key")
	}
	if err := validateBlockingTimeoutSeconds("BRPOP", timeoutSeconds); err != nil {
		return nil, err
	}
	args := []any{"BRPOP"}
	for _, key := range keys {
		args = append(args, key)
	}
	args = append(args, timeoutSeconds)
	value, err := s.client.typedReply(ctx, args...)
	return decodeBlockingListPop(s.client.codec, value, err, "BRPOP", keys)
}

// BLMove is [ListStore.Move] that waits up to timeoutSeconds for a value, 0
// without end. It returns nil when the time is up.
//
//	label, err := client.ListStore().BLMove(ctx, "{print}:waiting", "{print}:running", "LEFT", "RIGHT", 1)
func (s *ListStore) BLMove(ctx context.Context, source, destination, whereFrom, whereTo string, timeoutSeconds int64) (any, error) {
	if !validListDirection(whereFrom) || !validListDirection(whereTo) {
		return nil, errors.New("BLMOVE directions must be LEFT or RIGHT")
	}
	if err := validateBlockingTimeoutSeconds("BLMOVE", timeoutSeconds); err != nil {
		return nil, err
	}
	value, err := s.client.typedReply(ctx, "BLMOVE", source, destination, whereFrom, whereTo, timeoutSeconds)
	if err != nil || value == nil {
		return value, err
	}
	return s.client.codec.Decode(value)
}

// BLMPop takes up to count values from the first list that has any, from the
// end where ("LEFT" or "RIGHT"), and waits up to timeoutSeconds, which may have
// a fraction. It returns [key, values], or nil when the time is up. A nil count
// means 1.
//
//	ten := 10
//	reply, err := client.ListStore().BLMPop(ctx, 0.5, []string{"print:urgent", "print:normal"}, "LEFT", &ten)
func (s *ListStore) BLMPop(ctx context.Context, timeoutSeconds float64, keys []string, where string, count *int) (any, error) {
	if err := validateBlockingTimeoutSecondsFloat("BLMPOP", timeoutSeconds); err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, errors.New("BLMPOP requires at least one key")
	}
	if !validListDirection(where) {
		return nil, errors.New("BLMPOP direction must be LEFT or RIGHT")
	}
	if count != nil && *count <= 0 {
		return nil, errors.New("BLMPOP count must be positive")
	}
	args := []any{"BLMPOP", floatArg(timeoutSeconds), len(keys)}
	for _, key := range keys {
		args = append(args, key)
	}
	args = append(args, where)
	appendIntPtr(&args, "COUNT", count)
	value, err := s.client.typedReply(ctx, args...)
	return decodeBlockingListMPop(s.client.codec, value, err, keys, count)
}

func validListDirection(direction string) bool {
	return strings.EqualFold(direction, "LEFT") || strings.EqualFold(direction, "RIGHT")
}
