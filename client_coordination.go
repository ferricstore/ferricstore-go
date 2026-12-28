package ferricstore

import (
	"context"
	"errors"
	"fmt"
)

// CAS replaces the value of key only when it still is expected, so that two
// writers cannot overwrite each other. Use it for one key; use
// [Client.Transaction] with [Client.Watch] for several.
//
//	swapped, err := client.CAS(ctx, "order:1001:status", "open", "paid", nil)
//	if err != nil {
//		return err
//	}
//	if !swapped {
//		return errors.New("somebody else changed the order, read it again")
//	}
//
// It returns false when the value differs and when the key is missing. Both
// values go through the codec, and the stored bytes must match exactly; with
// [JSONCodec] a struct whose fields are in another order is a different value.
// ex sets a time to live in seconds; nil keeps the one the key has. Legacy
// command, kept for compatibility: ferricstore2 does not support it.
func (c *Client) CAS(ctx context.Context, key string, expected, value any, ex *int64) (bool, error) {
	if ex != nil {
		if err := validateNativeTTLSecondsV080("CAS", *ex); err != nil {
			return false, err
		}
	}
	encodedExpected, err := c.encode(expected)
	if err != nil {
		return false, err
	}
	encodedValue, err := c.encode(value)
	if err != nil {
		return false, err
	}
	args := []any{"CAS", key, encodedExpected, encodedValue}
	appendInt64Ptr(&args, "EX", ex)
	response, err := c.typedReply(ctx, args...)
	return responseOptionalBool(response, err)
}

// Lock takes a lock that ends by itself after ttlMS milliseconds, so that only
// one process does a job at a time. owner names the holder and must be unique,
// such as a random ID; the same owner may lock again.
//
//	owner := "report-worker-7:" + strconv.FormatInt(time.Now().UnixNano(), 36)
//	if _, err := client.Lock(ctx, "lock:nightly-report", owner, 60_000); err != nil {
//		return err // another owner holds the lock
//	}
//	defer client.Unlock(ctx, "lock:nightly-report", owner)
//
// A lock held by somebody else is an error whose text contains "lock is held by
// another owner", not false. The lock can end while the work still runs: call
// [Client.ExtendLock] in time, or use a Flow, whose fencing token refuses a
// late result. Legacy command, kept for compatibility: ferricstore2 does not
// support it.
func (c *Client) Lock(ctx context.Context, key, owner string, ttlMS int64) (bool, error) {
	if err := validateNativeTTLMSV080("LOCK", ttlMS, false); err != nil {
		return false, err
	}
	response, err := c.typedReply(ctx, "LOCK", key, owner, ttlMS)
	return responseOK(response, err)
}

// Unlock frees a lock that owner holds, and returns 1. When the lock has ended,
// or belongs to somebody else, it is an error, which tells you that the work
// was no longer protected.
//
//	released, err := client.Unlock(ctx, "lock:nightly-report", "report-worker-7")
//	if err != nil {
//		slog.Warn("the lock ended before the report was done", "error", err)
//	}
//	_ = released
func (c *Client) Unlock(ctx context.Context, key, owner string) (int64, error) {
	response, err := c.typedReply(ctx, "UNLOCK", key, owner)
	return requiredOneResponse("UNLOCK", response, err)
}

// ExtendLock gives a lock another ttlMS milliseconds from now, and returns 1.
// Call it at about a third of the time to live while long work runs. An error
// means that owner no longer holds the lock: stop the work.
//
//	ticker := time.NewTicker(20 * time.Second)
//	defer ticker.Stop()
//	for range ticker.C {
//		if _, err := client.ExtendLock(ctx, "lock:nightly-report", "report-worker-7", 60_000); err != nil {
//			return fmt.Errorf("lost the lock: %w", err)
//		}
//	}
func (c *Client) ExtendLock(ctx context.Context, key, owner string, ttlMS int64) (int64, error) {
	if err := validateNativeTTLMSV080("EXTEND", ttlMS, false); err != nil {
		return 0, err
	}
	response, err := c.typedReply(ctx, "EXTEND", key, owner, ttlMS)
	return requiredOneResponse("EXTEND", response, err)
}

// RateLimitAdd counts count events for key and says whether they fit under max
// in a sliding window of windowMS milliseconds. Use it to protect a login form
// or an API that allows a number of calls a minute.
//
//	result, err := client.RateLimitAdd(ctx, "login:203.0.113.9", 60_000, 5, 1)
//	if err != nil {
//		return err
//	}
//	if !result.Allowed() {
//		return fmt.Errorf("too many attempts, try again in %d ms", result.ResetMS)
//	}
//
// Denied events are not counted. All three numbers must be above 0. For work
// that should wait instead of failing, see [Client.LimitLease]. Legacy command,
// kept for compatibility: ferricstore2 does not support it.
func (c *Client) RateLimitAdd(ctx context.Context, key string, windowMS, max, count int64) (RateLimitResult, error) {
	if err := validateNativeWindowMSV080(windowMS); err != nil {
		return RateLimitResult{}, err
	}
	if max <= 0 {
		return RateLimitResult{}, errors.New("RATELIMIT.ADD maximum must be positive")
	}
	if count <= 0 {
		return RateLimitResult{}, errors.New("RATELIMIT.ADD count must be positive")
	}
	response, err := c.typedReply(ctx, "RATELIMIT.ADD", key, windowMS, max, count)
	if err != nil {
		return RateLimitResult{}, err
	}
	items, ok := response.([]any)
	if !ok || len(items) != 4 {
		return RateLimitResult{}, fmt.Errorf("expected ratelimit result array")
	}
	if items[0] == nil {
		return RateLimitResult{}, errors.New("invalid ratelimit status: response is nil")
	}
	status, err := responseString(items[0], nil)
	if err != nil {
		return RateLimitResult{}, fmt.Errorf("invalid ratelimit status: %w", err)
	}
	if status != "allowed" && status != "denied" {
		return RateLimitResult{}, fmt.Errorf("invalid ratelimit status %q", status)
	}
	resultCount, err := responseInt64(items[1], nil)
	if err != nil {
		return RateLimitResult{}, fmt.Errorf("invalid ratelimit count: %w", err)
	}
	if resultCount < 0 {
		return RateLimitResult{}, fmt.Errorf("invalid ratelimit count %d", resultCount)
	}
	remaining, err := responseInt64(items[2], nil)
	if err != nil {
		return RateLimitResult{}, fmt.Errorf("invalid ratelimit remaining: %w", err)
	}
	if remaining < 0 || remaining > max {
		return RateLimitResult{}, fmt.Errorf("invalid ratelimit remaining %d", remaining)
	}
	resetMS, err := responseInt64(items[3], nil)
	if err != nil {
		return RateLimitResult{}, fmt.Errorf("invalid ratelimit reset_ms: %w", err)
	}
	if resetMS < 0 || resetMS > windowMS {
		return RateLimitResult{}, fmt.Errorf("invalid ratelimit reset_ms %d", resetMS)
	}
	if err := validateRateLimitOutcome(status, resultCount, remaining, max, count); err != nil {
		return RateLimitResult{}, err
	}
	return RateLimitResult{Status: status, Count: resultCount, Remaining: remaining, ResetMS: resetMS}, nil
}

func validateRateLimitOutcome(status string, resultCount, remaining, maximum, increment int64) error {
	expectedRemaining := int64(0)
	if resultCount < maximum {
		expectedRemaining = maximum - resultCount
	}
	if remaining != expectedRemaining {
		return fmt.Errorf(
			"invalid ratelimit remaining %d for count %d and maximum %d",
			remaining, resultCount, maximum,
		)
	}
	switch status {
	case "allowed":
		if resultCount < increment || resultCount > maximum {
			return fmt.Errorf("invalid allowed ratelimit count %d", resultCount)
		}
	case "denied":
		if increment <= maximum && resultCount <= maximum-increment {
			return fmt.Errorf("invalid denied ratelimit count %d", resultCount)
		}
	}
	return nil
}

// KeyInfo tells how one key is stored: its type, size, time to live, and
// whether its value is in memory. Use it to find out why a read is slow or a
// value is still there. Legacy command, kept for compatibility: ferricstore2
// does not support it.
//
//	info, err := client.KeyInfo(ctx, "report:2026-12")
//	if err != nil {
//		return err
//	}
//	fmt.Println(info.Type, info.ValueSize, info.HotCacheStatus)
func (c *Client) KeyInfo(ctx context.Context, key string) (KeyInfo, error) {
	response, err := c.typedReply(ctx, "FERRICSTORE.KEY_INFO", key)
	if err != nil {
		return KeyInfo{}, err
	}
	raw, err := nativeMap(response)
	if err != nil {
		return KeyInfo{}, err
	}
	if raw["type"] == nil {
		return KeyInfo{}, errors.New("invalid key_info type: response is nil")
	}
	typeName, err := responseString(raw["type"], nil)
	if err != nil {
		return KeyInfo{}, fmt.Errorf("invalid key_info type: %w", err)
	}
	if typeName == "" {
		return KeyInfo{}, errors.New("invalid key_info type: response is empty")
	}
	valueSize, err := responseInt64(raw["value_size"], nil)
	if err != nil {
		return KeyInfo{}, fmt.Errorf("invalid key_info value_size: %w", err)
	}
	if valueSize < 0 {
		return KeyInfo{}, fmt.Errorf("invalid key_info value_size %d", valueSize)
	}
	ttlMS, err := responseInt64(raw["ttl_ms"], nil)
	if err != nil {
		return KeyInfo{}, fmt.Errorf("invalid key_info ttl_ms: %w", err)
	}
	if ttlMS < -2 {
		return KeyInfo{}, fmt.Errorf("invalid key_info ttl_ms %d", ttlMS)
	}
	if raw["hot_cache_status"] == nil {
		return KeyInfo{}, errors.New("invalid key_info hot_cache_status: response is nil")
	}
	hotCacheStatus, err := responseString(raw["hot_cache_status"], nil)
	if err != nil {
		return KeyInfo{}, fmt.Errorf("invalid key_info hot_cache_status: %w", err)
	}
	if hotCacheStatus != "hot" && hotCacheStatus != "cold" {
		return KeyInfo{}, fmt.Errorf("invalid key_info hot_cache_status %q", hotCacheStatus)
	}
	lastWriteShard, err := responseInt64(raw["last_write_shard"], nil)
	if err != nil {
		return KeyInfo{}, fmt.Errorf("invalid key_info last_write_shard: %w", err)
	}
	if lastWriteShard < 0 {
		return KeyInfo{}, fmt.Errorf("invalid key_info last_write_shard %d", lastWriteShard)
	}
	if typeName == "none" {
		if valueSize != 0 || ttlMS != -2 || hotCacheStatus != "cold" {
			return KeyInfo{}, errors.New("invalid key_info metadata for missing key")
		}
	} else if ttlMS == -2 {
		return KeyInfo{}, errors.New("invalid key_info ttl_ms -2 for existing key")
	}
	return KeyInfo{
		Type:           typeName,
		ValueSize:      valueSize,
		TTLMS:          ttlMS,
		HotCacheStatus: hotCacheStatus,
		LastWriteShard: lastWriteShard,
		Raw:            raw,
	}, nil
}
