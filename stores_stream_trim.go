package ferricstore

import (
	"context"
	"errors"
	"fmt"
)

// StreamTrimOptions says what [StreamStore.TrimWithOptions] keeps. Set exactly
// one of MaxLen and MinID.
//
//	newest := int64(10_000)
//	removed, err := client.Stream().TrimWithOptions(ctx, "events:orders", ferricstore.StreamTrimOptions{MaxLen: &newest})
type StreamTrimOptions struct {
	// MaxLen keeps this many entries, the newest ones; 0 removes all.
	MaxLen *int64
	// MinID removes the entries with a smaller ID, which means those older than
	// a time.
	MinID string
	// Approximate allows the server to keep some more entries. Today the server
	// trims exactly either way.
	Approximate bool
}

// TrimWithOptions removes old entries and returns how many. Call it from time
// to time when the producers do not trim.
//
//	monthAgo := strconv.FormatInt(time.Now().AddDate(0, -1, 0).UnixMilli(), 10)
//	removed, err := client.Stream().TrimWithOptions(ctx, "events:orders", ferricstore.StreamTrimOptions{MinID: monthAgo})
func (s *StreamStore) TrimWithOptions(
	ctx context.Context,
	key string,
	opt StreamTrimOptions,
) (int64, error) {
	if err := validateStreamTrimOptions(opt); err != nil {
		return 0, err
	}
	args := []any{"XTRIM", key}
	if opt.MaxLen != nil {
		args = append(args, "MAXLEN")
		if opt.Approximate {
			args = append(args, "~")
		}
		args = append(args, *opt.MaxLen)
	} else {
		args = append(args, "MINID")
		if opt.Approximate {
			args = append(args, "~")
		}
		args = append(args, opt.MinID)
	}
	value, err := s.client.typedReply(ctx, args...)
	return nonNegativeInt64Response("XTRIM", value, err)
}

func validateStreamTrimOptions(opt StreamTrimOptions) error {
	if (opt.MaxLen == nil) == (opt.MinID == "") {
		return errors.New("XTRIM requires exactly one of MAXLEN or MINID")
	}
	if opt.MaxLen != nil && *opt.MaxLen < 0 {
		return errors.New("XTRIM MAXLEN must be non-negative")
	}
	if opt.MinID != "" {
		if !validStreamIDOrPartialText(opt.MinID) {
			return fmt.Errorf("XTRIM MINID has invalid stream ID %q", opt.MinID)
		}
	}
	return nil
}
