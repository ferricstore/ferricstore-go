package ferricstore

import (
	"context"
	"errors"
)

// ZAddOptions sets conditions for [SortedSetStore.AddWithOptions]. NX excludes
// the others, and GT excludes LT.
//
//	// Keep the best time of each runner.
//	changed, err := client.SortedSet().AddWithOptions(ctx, "race:5k",
//		ferricstore.ZAddOptions{LT: true, CH: true},
//		ferricstore.ZAddMember{Score: 1_490, Member: "mira"})
type ZAddOptions struct {
	// NX only adds new members and changes no score.
	NX bool
	// XX only changes members that exist and adds none.
	XX bool
	// GT changes a score only to a higher one. New members are still added.
	GT bool
	// LT changes a score only to a lower one. New members are still added.
	LT bool
	// CH returns how many members were added or changed, instead of only added.
	CH bool
}

// AddWithOptions is [SortedSetStore.Add] under conditions, such as "only when
// the score gets better".
//
//	changed, err := client.SortedSet().AddWithOptions(ctx, "board:december",
//		ferricstore.ZAddOptions{GT: true, CH: true}, // CH: count changes, not only new members
//		ferricstore.ZAddMember{Score: 130, Member: "mira"})
//
// On a native connection use an even number of options, as here: one option
// alone, or three, is refused with "ZADD requires key and score/member pairs".
func (s *SortedSetStore) AddWithOptions(ctx context.Context, key string, opt ZAddOptions, members ...ZAddMember) (int64, error) {
	if opt.NX && opt.XX {
		return 0, errors.New("ZADD NX and XX are mutually exclusive")
	}
	if opt.GT && opt.LT {
		return 0, errors.New("ZADD GT and LT are mutually exclusive")
	}
	if opt.NX && (opt.GT || opt.LT) {
		return 0, errors.New("ZADD NX cannot be combined with GT or LT")
	}
	if len(members) == 0 {
		return 0, nil
	}
	if err := validateZAddMembers(members); err != nil {
		return 0, err
	}
	args := make([]any, 2, len(members)*2+7)
	args[0], args[1] = "ZADD", key
	if opt.NX {
		args = append(args, "NX")
	}
	if opt.XX {
		args = append(args, "XX")
	}
	if opt.GT {
		args = append(args, "GT")
	}
	if opt.LT {
		args = append(args, "LT")
	}
	if opt.CH {
		args = append(args, "CH")
	}
	for _, member := range members {
		encoded, err := s.client.encode(member.Member)
		if err != nil {
			return 0, err
		}
		args = append(args, member.Score, encoded)
	}
	value, err := s.client.typedReply(ctx, args...)
	return boundedCountResponse("ZADD", len(members), value, err)
}

// Score returns the score of a member. A missing member is the error [ErrNil].
//
//	points, err := client.SortedSet().Score(ctx, "board:december", "mira")
//	if errors.Is(err, ferricstore.ErrNil) {
//		points, err = 0, nil // has not played yet
//	}
func (s *SortedSetStore) Score(ctx context.Context, key string, member any) (float64, error) {
	encoded, err := s.client.encode(member)
	if err != nil {
		return 0, err
	}
	value, err := s.client.typedReply(ctx, "ZSCORE", key, encoded)
	return responseFloat64(value, err)
}

// Rank returns the position of a member, 0 for the lowest score. A missing
// member is the error [ErrNil].
//
//	position, err := client.SortedSet().Rank(ctx, "race:5k", "mira")
//	if err == nil {
//		fmt.Println("place", position+1) // the shortest time is first
//	}
func (s *SortedSetStore) Rank(ctx context.Context, key string, member any) (int64, error) {
	return s.rank(ctx, "ZRANK", key, member)
}

// RevRank returns the position of a member counted from the highest score, 0
// for the best. A missing member is the error [ErrNil].
//
//	position, err := client.SortedSet().RevRank(ctx, "board:december", "mira")
func (s *SortedSetStore) RevRank(ctx context.Context, key string, member any) (int64, error) {
	return s.rank(ctx, "ZREVRANK", key, member)
}

func (s *SortedSetStore) rank(ctx context.Context, command, key string, member any) (int64, error) {
	encoded, err := s.client.encode(member)
	if err != nil {
		return 0, err
	}
	value, err := s.client.typedReply(ctx, command, key, encoded)
	return nonNegativeInt64Response(command, value, err)
}

// RevRange returns the members from position start to stop, highest score
// first.
//
//	top, err := client.SortedSet().RevRange(ctx, "board:december", 0, 9)
func (s *SortedSetStore) RevRange(ctx context.Context, key string, start, stop int64) ([]any, error) {
	value, err := s.client.typedReply(ctx, "ZREVRANGE", key, start, stop)
	return decodeArray(s.client.codec, value, err)
}

// Card returns the number of members, and 0 for a missing set.
//
//	players, err := client.SortedSet().Card(ctx, "board:december")
func (s *SortedSetStore) Card(ctx context.Context, key string) (int64, error) {
	value, err := s.client.typedReply(ctx, "ZCARD", key)
	return nonNegativeInt64Response("ZCARD", value, err)
}

// Rem removes members and returns how many were there.
//
//	removed, err := client.SortedSet().Rem(ctx, "board:december", "tom")
func (s *SortedSetStore) Rem(ctx context.Context, key string, members ...any) (int64, error) {
	if len(members) == 0 {
		return 0, nil
	}
	args := make([]any, 2, len(members)+2)
	args[0], args[1] = "ZREM", key
	for _, member := range members {
		encoded, err := s.client.encode(member)
		if err != nil {
			return 0, err
		}
		args = append(args, encoded)
	}
	value, err := s.client.typedReply(ctx, args...)
	return boundedCountResponse("ZREM", len(members), value, err)
}

// IncrBy adds to the score of a member and returns the new score. A missing
// member starts at 0, and a negative number subtracts.
//
//	points, err := client.SortedSet().IncrBy(ctx, "board:december", 10, "mira")
func (s *SortedSetStore) IncrBy(ctx context.Context, key string, increment float64, member any) (float64, error) {
	if err := validateFiniteFloat("ZINCRBY", increment); err != nil {
		return 0, err
	}
	encoded, err := s.client.encode(member)
	if err != nil {
		return 0, err
	}
	value, err := s.client.typedReply(ctx, "ZINCRBY", key, increment, encoded)
	return responseFloat64(value, err)
}

// Count returns how many members have a score between min and max. The bounds
// are text: "10" includes 10, "(10" excludes it, and "-inf" and "+inf" have no
// limit.
//
//	passed, err := client.SortedSet().Count(ctx, "exam:math", "50", "+inf")
func (s *SortedSetStore) Count(ctx context.Context, key, min, max string) (int64, error) {
	value, err := s.client.typedReply(ctx, "ZCOUNT", key, min, max)
	return nonNegativeInt64Response("ZCOUNT", value, err)
}

func validateZAddMembers(members []ZAddMember) error {
	for _, member := range members {
		if err := validateFiniteFloat("ZADD score", member.Score); err != nil {
			return err
		}
	}
	return nil
}

// PopMin takes out the members with the lowest scores and returns them as
// member, score, member, score. A nil count takes one; an empty set gives an
// empty list.
//
//	reply, err := client.SortedSet().PopMin(ctx, "to-call", nil)
//	if err != nil {
//		return err
//	}
//	if pair := reply.([]any); len(pair) == 2 {
//		fmt.Printf("call %s\n", pair[0])
//	}
func (s *SortedSetStore) PopMin(ctx context.Context, key string, count *int) (any, error) {
	return s.zpop(ctx, "ZPOPMIN", key, count)
}

// PopMax takes out the members with the highest scores, in the form of
// [SortedSetStore.PopMin].
//
//	three := 3
//	winners, err := client.SortedSet().PopMax(ctx, "raffle-points", &three)
func (s *SortedSetStore) PopMax(ctx context.Context, key string, count *int) (any, error) {
	return s.zpop(ctx, "ZPOPMAX", key, count)
}

func (s *SortedSetStore) zpop(ctx context.Context, command, key string, count *int) (any, error) {
	if count != nil && *count < 0 {
		return nil, errors.New(command + " count must be non-negative")
	}
	args := []any{command, key}
	if count != nil {
		args = append(args, *count)
	}
	value, err := s.client.typedReply(ctx, args...)
	maximum := uint64(1)
	if count != nil {
		maximum = uint64(*count)
	}
	order := sortedSetScoresAscending
	if command == "ZPOPMAX" {
		order = sortedSetScoresDescending
	}
	return decodeSortedSetPairs(s.client.codec, value, err, maximum, true, order, command)
}

// RandMember returns members picked at random and leaves them in the set. count
// works as in [SetStore.RandMember]; withScores adds the score after each
// member and needs a count.
//
//	one := 1
//	picked, err := client.SortedSet().RandMember(ctx, "board:december", &one, true)
func (s *SortedSetStore) RandMember(ctx context.Context, key string, count *int, withScores bool) (any, error) {
	if err := validateRandomReplacementCount("ZRANDMEMBER", count); err != nil {
		return nil, err
	}
	if withScores && count == nil {
		return nil, errors.New("ZRANDMEMBER WITHSCORES requires count")
	}
	args := []any{"ZRANDMEMBER", key}
	if count != nil {
		args = append(args, *count)
	}
	if withScores {
		args = append(args, "WITHSCORES")
	}
	value, err := s.client.typedReply(ctx, args...)
	if value == nil || err != nil {
		return value, err
	}
	if count == nil {
		return decodeValue(s.client.codec, value)
	}
	maximum := countMagnitude(*count)
	if withScores {
		return decodeSortedSetPairs(s.client.codec, value, nil, maximum, true, sortedSetScoresUnordered, "ZRANDMEMBER")
	}
	return decodeArrayWithLimit(s.client.codec, value, nil, maximum, "ZRANDMEMBER")
}

// MScore returns the scores of several members in their order. A missing member
// gives NaN, which [math.IsNaN] recognizes.
//
//	scores, err := client.SortedSet().MScore(ctx, "board:december", "mira", "nobody")
//	if err != nil {
//		return err
//	}
//	fmt.Println(math.IsNaN(scores[1])) // true
func (s *SortedSetStore) MScore(ctx context.Context, key string, members ...any) ([]float64, error) {
	if len(members) == 0 {
		return nil, nil
	}
	args := make([]any, 2, len(members)+2)
	args[0], args[1] = "ZMSCORE", key
	for _, member := range members {
		encoded, err := s.client.encode(member)
		if err != nil {
			return nil, err
		}
		args = append(args, encoded)
	}
	value, err := s.client.typedReply(ctx, args...)
	return nullableFloatArrayExact(value, err, len(members), "ZMSCORE")
}

// RangeByScore returns the members with a score between min and max, lowest
// first, with the bounds of [SortedSetStore.Count]. withScores adds the score
// after each member. limitOffset and limitCount return one page and go
// together; nil returns all.
//
//	// Reminders that are due now.
//	offset, count := int64(0), int64(100)
//	due, err := client.SortedSet().RangeByScore(ctx, "reminders", "-inf",
//		strconv.FormatInt(time.Now().Unix(), 10), false, &offset, &count)
func (s *SortedSetStore) RangeByScore(ctx context.Context, key, min, max string, withScores bool, limitOffset, limitCount *int64) (any, error) {
	if (limitOffset == nil) != (limitCount == nil) {
		return nil, errors.New("ZRANGEBYSCORE LIMIT requires both offset and count")
	}
	if limitOffset != nil && *limitOffset < 0 {
		return nil, errors.New("ZRANGEBYSCORE LIMIT offset must be non-negative")
	}
	args := []any{"ZRANGEBYSCORE", key, min, max}
	if withScores {
		args = append(args, "WITHSCORES")
	}
	if limitOffset != nil && limitCount != nil {
		args = append(args, "LIMIT", *limitOffset, *limitCount)
	}
	value, err := s.client.typedReply(ctx, args...)
	if withScores {
		maximum, limited := rangeResultLimit(limitCount)
		return decodeSortedSetPairs(s.client.codec, value, err, maximum, limited, sortedSetScoresAscending, "ZRANGEBYSCORE")
	}
	if maximum, limited := rangeResultLimit(limitCount); limited {
		return decodeArrayWithLimit(s.client.codec, value, err, maximum, "ZRANGEBYSCORE")
	}
	return decodeArray(s.client.codec, value, err)
}

// RevRangeByScore is [SortedSetStore.RangeByScore] with the highest score
// first. Note the order of the bounds: max comes before min.
//
//	best, err := client.SortedSet().RevRangeByScore(ctx, "board:december", "+inf", "100", true, nil, nil)
func (s *SortedSetStore) RevRangeByScore(ctx context.Context, key, max, min string, withScores bool, limitOffset, limitCount *int64) (any, error) {
	if (limitOffset == nil) != (limitCount == nil) {
		return nil, errors.New("ZREVRANGEBYSCORE LIMIT requires both offset and count")
	}
	if limitOffset != nil && *limitOffset < 0 {
		return nil, errors.New("ZREVRANGEBYSCORE LIMIT offset must be non-negative")
	}
	args := []any{"ZREVRANGEBYSCORE", key, max, min}
	if withScores {
		args = append(args, "WITHSCORES")
	}
	if limitOffset != nil && limitCount != nil {
		args = append(args, "LIMIT", *limitOffset, *limitCount)
	}
	value, err := s.client.typedReply(ctx, args...)
	if withScores {
		maximum, limited := rangeResultLimit(limitCount)
		return decodeSortedSetPairs(s.client.codec, value, err, maximum, limited, sortedSetScoresDescending, "ZREVRANGEBYSCORE")
	}
	if maximum, limited := rangeResultLimit(limitCount); limited {
		return decodeArrayWithLimit(s.client.codec, value, err, maximum, "ZREVRANGEBYSCORE")
	}
	return decodeArray(s.client.codec, value, err)
}

// Scan starts to walk over a large sorted set in small steps, with the
// arguments of [HashStore.Scan]. The reply holds the next cursor and then
// member, score, member, score as stored bytes.
//
//	reply, err := client.SortedSet().Scan(ctx, "board:december", 0, "", nil)
//	if err != nil {
//		return err
//	}
//	pairs := reply.([]any)[1].([]any)
//	fmt.Println(len(pairs)/2, "members in this step")
func (s *SortedSetStore) Scan(ctx context.Context, key string, cursor int64, match string, count *int) (any, error) {
	return s.scanCursor(ctx, key, cursor, match, count)
}

// ScanCursor continues [SortedSetStore.Scan] with the cursor of the previous
// step, until the cursor is "0".
//
//	var cursor any = "0"
//	for {
//		reply, err := client.SortedSet().ScanCursor(ctx, "board:december", cursor, "", nil)
//		if err != nil {
//			return err
//		}
//		step := reply.([]any)
//		fmt.Println(len(step[1].([]any)) / 2)
//		cursor = step[0]
//		if string(cursor.([]byte)) == "0" {
//			break
//		}
//	}
func (s *SortedSetStore) ScanCursor(ctx context.Context, key string, cursor any, match string, count *int) (any, error) {
	return s.scanCursor(ctx, key, cursor, match, count)
}

func (s *SortedSetStore) scanCursor(ctx context.Context, key string, cursor any, match string, count *int) (any, error) {
	normalizedCursor, err := normalizeScanCursor(cursor, true)
	if err != nil {
		return nil, err
	}
	if err := validateScanCount(count); err != nil {
		return nil, err
	}
	args := []any{"ZSCAN", key, normalizedCursor}
	if match != "" {
		args = append(args, "MATCH", match)
	}
	appendScanCount(&args, count)
	value, err := s.client.typedReply(ctx, args...)
	return decodeCollectionScan(s.client.codec, value, err, sortedSetCollectionScan, "ZSCAN")
}

func rangeResultLimit(count *int64) (uint64, bool) {
	if count == nil || *count < 0 {
		return 0, false
	}
	return uint64(*count), true
}
