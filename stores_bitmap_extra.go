package ferricstore

import (
	"context"
	"errors"
	"strings"
)

// Pos returns the offset of the first bit that is 0 or 1. start and end limit
// the search to these bytes, not bits, and nil means the whole value. It
// returns -1 when there is none. Use it to find a free seat.
//
//	seat, err := client.Bitmap().Pos(ctx, "seats:hall-2", 0, nil, nil)
//	if err != nil {
//		return err
//	}
//	_, err = client.Bitmap().SetBit(ctx, "seats:hall-2", seat, 1)
func (s *BitmapStore) Pos(ctx context.Context, key string, bit int, start, end *int64) (int64, error) {
	if err := validateBitValue(bit); err != nil {
		return 0, err
	}
	if end != nil && start == nil {
		return 0, errors.New("BITPOS end requires start")
	}
	args := []any{"BITPOS", key, bit}
	if start != nil {
		args = append(args, *start)
	}
	if end != nil {
		args = append(args, *end)
	}
	value, err := s.client.typedReply(ctx, args...)
	return bitmapPositionResponse(value, err)
}

// Op combines bitmaps bit by bit with "AND", "OR", "XOR" or "NOT", writes the
// result into destination and returns its length in bytes. NOT takes one key.
// All keys must share a hash slot.
//
//	// Users who were active on both days.
//	_, err := client.Bitmap().Op(ctx, "AND", "{active}:both", "{active}:monday", "{active}:tuesday")
//	if err != nil {
//		return err
//	}
//	users, err := client.Bitmap().Count(ctx, "{active}:both")
func (s *BitmapStore) Op(ctx context.Context, operation, destination string, keys ...string) (int64, error) {
	operation = strings.ToUpper(operation)
	switch operation {
	case "AND", "OR", "XOR":
		if len(keys) == 0 {
			return 0, errors.New("BITOP requires at least one source key")
		}
	case "NOT":
		if len(keys) != 1 {
			return 0, errors.New("BITOP NOT requires exactly one source key")
		}
	default:
		return 0, errors.New("BITOP operation must be AND, OR, XOR, or NOT")
	}
	args := []any{"BITOP", operation, destination}
	for _, key := range keys {
		args = append(args, key)
	}
	value, err := s.client.typedReply(ctx, args...)
	return nonNegativeInt64Response("BITOP", value, err)
}

// Merge writes the union of several counters into destination, for a monthly
// total from daily ones. All keys must share a hash slot.
//
//	err := client.HyperLogLog().Merge(ctx, "{visitors}:weekend", "{visitors}:saturday", "{visitors}:sunday")
func (s *HyperLogLogStore) Merge(ctx context.Context, destination string, sources ...string) error {
	if len(sources) == 0 {
		return errors.New("PFMERGE requires at least one source key")
	}
	args := []any{"PFMERGE", destination}
	for _, source := range sources {
		args = append(args, source)
	}
	return s.client.typedStatus(ctx, args...)
}
