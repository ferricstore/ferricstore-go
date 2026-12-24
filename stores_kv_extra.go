package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
)

const maxSetRangeOffset int64 = 536_870_911

// SetOptions adds a condition or a time to live to
// [KeyValueStore.SetWithOptions]. Use at most one of the expiry fields and
// KeepTTL, and at most one of NX and XX.
//
//	seconds := int64(600)
//	first, err := client.KV().SetWithOptions(ctx, "seen:message-77", "1", ferricstore.SetOptions{
//		NX:        true,
//		EXSeconds: &seconds,
//	})
//	if err != nil {
//		return err
//	}
//	if first == nil {
//		return nil // handled in the last ten minutes
//	}
type SetOptions struct {
	// EXSeconds removes the key after this many seconds.
	EXSeconds *int64
	// PXMilliseconds removes the key after this many milliseconds.
	PXMilliseconds *int64
	// EXATSeconds removes the key at this time, in seconds since 1970.
	EXATSeconds *int64
	// PXATMillis removes the key at this time, in milliseconds since 1970.
	PXATMillis *int64
	// NX writes only when the key does not exist yet.
	NX bool
	// XX writes only when the key exists already.
	XX bool
	// Get returns the old value instead of true, or nil when there was none.
	Get bool
	// KeepTTL keeps the time to live the key has; without it a write makes the
	// key permanent.
	KeepTTL bool
}

// SetWithOptions stores a value under conditions. It returns true when it wrote
// and nil when NX or XX prevented it; with Get it returns the old value.
//
//	// Change the draft and let it expire when it would have anyway.
//	_, err := client.KV().SetWithOptions(ctx, "draft:9", "Dear customer, ...",
//		ferricstore.SetOptions{KeepTTL: true})
//
// With both Get and NX, nil means that the key was free and is now set.
func (s *KeyValueStore) SetWithOptions(ctx context.Context, key string, value any, opt SetOptions) (any, error) {
	if err := validateSetOptions(opt); err != nil {
		return nil, err
	}
	if err := validatePublicV080StringKey(key); err != nil {
		return nil, err
	}
	encoded, err := s.client.encode(value)
	if err != nil {
		return nil, err
	}
	args := []any{"SET", key, encoded}
	appendInt64Ptr(&args, "EX", opt.EXSeconds)
	appendInt64Ptr(&args, "PX", opt.PXMilliseconds)
	appendInt64Ptr(&args, "EXAT", opt.EXATSeconds)
	appendInt64Ptr(&args, "PXAT", opt.PXATMillis)
	if opt.NX {
		args = append(args, "NX")
	}
	if opt.XX {
		args = append(args, "XX")
	}
	if opt.Get {
		args = append(args, "GET")
	}
	if opt.KeepTTL {
		args = append(args, "KEEPTTL")
	}
	response, err := s.commandReply(ctx, args...)
	if err != nil {
		return response, err
	}
	if !opt.Get {
		// The dedicated native v1 SET schema returns a boolean for conditional
		// writes, while COMMAND_EXEC-compatible transports return OK/nil.
		// Normalize the native false result to the existing nil contract and
		// preserve true as the successful native acknowledgement.
		if applied, ok := response.(bool); ok && (opt.NX || opt.XX) {
			if !applied {
				return nil, nil
			}
			return response, nil
		}
		if response == nil && (opt.NX || opt.XX) {
			return nil, nil
		}
		_, err := responseOK(response, nil)
		return response, err
	}
	if response == nil {
		return nil, nil
	}
	return s.client.codec.Decode(response)
}

func validateSetOptions(opt SetOptions) error {
	if opt.NX && opt.XX {
		return errors.New("SET NX and XX options are mutually exclusive")
	}
	expiryModes := countPresentInt64(opt.EXSeconds, opt.PXMilliseconds, opt.EXATSeconds, opt.PXATMillis)
	if expiryModes > 1 {
		return errors.New("SET accepts only one expiration option")
	}
	if opt.KeepTTL && expiryModes != 0 {
		return errors.New("SET KEEPTTL and expiration options are mutually exclusive")
	}
	if err := validatePositiveExpiryOptions("SET", opt.EXSeconds, opt.PXMilliseconds, opt.EXATSeconds, opt.PXATMillis); err != nil {
		return err
	}
	return validateExpiryOptionBounds("SET", opt.EXSeconds, opt.PXMilliseconds, opt.EXATSeconds, opt.PXATMillis)
}

// MSet stores several values in one step: other clients see all of them or
// none. The keys must share one hash slot, which a common tag in braces
// ensures; otherwise it is an error and nothing is written. An empty map does
// nothing.
//
//	err := client.KV().MSet(ctx, map[string]any{
//		"{order:1001}:status": "paid",
//		"{order:1001}:total":  "4200",
//	})
//
// For values that need not change together, [Client.Pipeline] has no such rule.
func (s *KeyValueStore) MSet(ctx context.Context, values map[string]any) error {
	if len(values) == 0 {
		return nil
	}
	keys := mapKeysForCodec(values, s.client.codec)
	if err := validatePublicV080StringKeys(keys); err != nil {
		return err
	}
	if err := validateSameSlotStringKeys("MSET", keys); err != nil {
		return err
	}
	if bulk, ok := s.client.exec.(keyValueBulkExecutor); ok {
		encodedValues := make([]any, 0, len(values))
		for _, key := range keys {
			encoded, err := s.client.encode(values[key])
			if err != nil {
				return err
			}
			encodedValues = append(encodedValues, encoded)
		}
		return s.commandStatusDirect(ctx, func() (any, error) {
			return bulk.keyValueMSet(ctx, keys, encodedValues)
		}, func() []any {
			args := make([]any, 1, 1+2*len(keys))
			args[0] = "MSET"
			for index, key := range keys {
				args = append(args, key, encodedValues[index])
			}
			return args
		})
	}
	sort.Strings(keys)
	args := make([]any, 1, 1+2*len(values))
	args[0] = "MSET"
	for _, key := range keys {
		encoded, err := s.client.encode(values[key])
		if err != nil {
			return err
		}
		args = append(args, key, encoded)
	}
	return s.commandStatus(ctx, args...)
}

// MSetNX is [KeyValueStore.MSet] that writes only when none of the keys exists.
// It returns false, and writes nothing, when one does. An empty map is an
// error.
//
//	created, err := client.KV().MSetNX(ctx, map[string]any{
//		"{user:7}:name":  "Mira",
//		"{user:7}:email": "mira@example.com",
//	})
//	if err == nil && !created {
//		return errors.New("this user exists")
//	}
func (s *KeyValueStore) MSetNX(ctx context.Context, values map[string]any) (bool, error) {
	if len(values) == 0 {
		return false, errors.New("MSETNX requires at least one key/value pair")
	}
	keys := mapKeysForCodec(values, s.client.codec)
	if err := validatePublicV080StringKeys(keys); err != nil {
		return false, err
	}
	if err := validateSameSlotStringKeys("MSETNX", keys); err != nil {
		return false, err
	}
	if bulk, ok := s.client.exec.(keyValueMSetNXExecutor); ok {
		encodedValues := make([]any, 0, len(values))
		for _, key := range keys {
			encoded, err := s.client.encode(values[key])
			if err != nil {
				return false, err
			}
			encodedValues = append(encodedValues, encoded)
		}
		response, err := s.commandReplyDirect(ctx, func() (any, error) {
			return bulk.keyValueMSetNX(ctx, keys, encodedValues)
		}, func() []any {
			args := make([]any, 1, 1+2*len(keys))
			args[0] = "MSETNX"
			for index, key := range keys {
				args = append(args, key, encodedValues[index])
			}
			return args
		})
		return responseBool(response, err)
	}
	args := make([]any, 1, 1+2*len(values))
	args[0] = "MSETNX"
	for _, key := range keys {
		encoded, err := s.client.encode(values[key])
		if err != nil {
			return false, err
		}
		args = append(args, key, encoded)
	}
	response, err := s.commandReply(ctx, args...)
	return responseBool(response, err)
}

// IncrBy adds a number to a counter and returns the new value. A missing key
// counts as 0.
//
//	cents, err := client.KV().IncrBy(ctx, "revenue:2026-12-25", 4_200)
func (s *KeyValueStore) IncrBy(ctx context.Context, key string, increment int64) (int64, error) {
	value, err := s.commandReply(ctx, "INCRBY", key, increment)
	return responseInt64(value, err)
}

// DecrBy subtracts a number from a counter and returns the new value, which can
// go below 0.
//
//	left, err := client.KV().DecrBy(ctx, "credits:user-7", 25)
func (s *KeyValueStore) DecrBy(ctx context.Context, key string, decrement int64) (int64, error) {
	value, err := s.commandReply(ctx, "DECRBY", key, decrement)
	return responseInt64(value, err)
}

// IncrByFloat adds a number with a fraction and returns the new value.
// Fractions are not exact, so count money in cents with [KeyValueStore.IncrBy].
//
//	hours, err := client.KV().IncrByFloat(ctx, "gpu-hours:tenant-acme", 0.25)
func (s *KeyValueStore) IncrByFloat(ctx context.Context, key string, increment float64) (float64, error) {
	if math.IsNaN(increment) || math.IsInf(increment, 0) {
		return 0, errors.New("INCRBYFLOAT increment must be finite")
	}
	value, err := s.commandReply(ctx, "INCRBYFLOAT", key, increment)
	return responseFloat64(value, err)
}

// Append adds text to the end of a value and returns the new length in bytes. A
// missing key starts empty. The text is a string or bytes and does not go
// through the codec, so do not mix it with [JSONCodec] values.
//
//	size, err := client.KV().Append(ctx, "log:build-88", "step 3 done\n")
func (s *KeyValueStore) Append(ctx context.Context, key string, value any) (int64, error) {
	if err := validateRawMutationValue("APPEND", value); err != nil {
		return 0, err
	}
	response, err := s.commandReply(ctx, "APPEND", key, value)
	return keyValueLengthResponse("APPEND", response, err)
}

// StrLen returns the length of the stored value in bytes, and 0 for a missing
// key. Use it to check a size without reading the value.
//
//	size, err := client.KV().StrLen(ctx, "report:2026-12")
//	if err == nil && size > 10<<20 {
//		return errors.New("the report is too large to send by e-mail")
//	}
func (s *KeyValueStore) StrLen(ctx context.Context, key string) (int64, error) {
	value, err := s.commandReply(ctx, "STRLEN", key)
	return keyValueLengthResponse("STRLEN", value, err)
}

// GetSet stores a value and returns the one it replaces, or nil when there was
// none.
//
//	previous, err := client.KV().GetSet(ctx, "deployed-version", "v42")
//	if err != nil {
//		return err
//	}
//	fmt.Printf("replaced %s\n", previous)
func (s *KeyValueStore) GetSet(ctx context.Context, key string, value any) (any, error) {
	if err := validatePublicStringKey(key); err != nil {
		return nil, err
	}
	encoded, err := s.client.encode(value)
	if err != nil {
		return nil, err
	}
	response, err := s.commandReply(ctx, "GETSET", key, encoded)
	if err != nil || response == nil {
		return response, err
	}
	return s.client.codec.Decode(response)
}

// GetDel returns a value and removes the key in one step, so that only one
// caller gets it. A missing key gives nil. It suits a one-time code.
//
//	user, err := client.KV().GetDel(ctx, "login-code:8841")
//	if err != nil {
//		return err
//	}
//	if user == nil {
//		return errors.New("this code is wrong or was used before")
//	}
func (s *KeyValueStore) GetDel(ctx context.Context, key string) (any, error) {
	response, err := s.commandReply(ctx, "GETDEL", key)
	if err != nil || response == nil {
		return response, err
	}
	return s.client.codec.Decode(response)
}

// GetEXOptions says what [KeyValueStore.GetEX] does to the time to live of the
// key. Set exactly one field, or none to leave it alone.
//
//	halfHour := int64(1_800)
//	user, err := client.KV().GetEX(ctx, "session:42", ferricstore.GetEXOptions{EXSeconds: &halfHour})
type GetEXOptions struct {
	// EXSeconds lets the key live for this many seconds from now.
	EXSeconds *int64
	// PXMilliseconds lets the key live for this many milliseconds from now.
	PXMilliseconds *int64
	// EXATSeconds removes the key at this time, in seconds since 1970.
	EXATSeconds *int64
	// PXATMillis removes the key at this time, in milliseconds since 1970.
	PXATMillis *int64
	// Persist takes the time to live away, so that the key stays.
	Persist bool
}

// GetEX returns a value and sets a new time to live in the same step, which
// keeps a session alive while it is used. A missing key gives nil.
//
//	halfHour := int64(1_800)
//	user, err := client.KV().GetEX(ctx, "session:42", ferricstore.GetEXOptions{EXSeconds: &halfHour})
//	if err == nil && user == nil {
//		return errors.New("the session has ended")
//	}
func (s *KeyValueStore) GetEX(ctx context.Context, key string, opt GetEXOptions) (any, error) {
	if countPresentInt64(opt.EXSeconds, opt.PXMilliseconds, opt.EXATSeconds, opt.PXATMillis)+boolInt(opt.Persist) > 1 {
		return nil, errors.New("GETEX accepts only one expiration or PERSIST option")
	}
	if err := validatePositiveExpiryOptions("GETEX", opt.EXSeconds, opt.PXMilliseconds, opt.EXATSeconds, opt.PXATMillis); err != nil {
		return nil, err
	}
	if err := validateExpiryOptionBounds("GETEX", opt.EXSeconds, opt.PXMilliseconds, opt.EXATSeconds, opt.PXATMillis); err != nil {
		return nil, err
	}
	args := []any{"GETEX", key}
	appendInt64Ptr(&args, "EX", opt.EXSeconds)
	appendInt64Ptr(&args, "PX", opt.PXMilliseconds)
	appendInt64Ptr(&args, "EXAT", opt.EXATSeconds)
	appendInt64Ptr(&args, "PXAT", opt.PXATMillis)
	if opt.Persist {
		args = append(args, "PERSIST")
	}
	response, err := s.commandReply(ctx, args...)
	if err != nil || response == nil {
		return response, err
	}
	return s.client.codec.Decode(response)
}

// SetNX stores a value only when the key is free, and says whether it did. The
// key never expires; use [KeyValueStore.SetWithOptions] for a claim that should
// end by itself, or [Client.Lock] for a lock.
//
//	taken, err := client.KV().SetNX(ctx, "username:mira", "user-7")
//	if err == nil && !taken {
//		return errors.New("this name is taken")
//	}
func (s *KeyValueStore) SetNX(ctx context.Context, key string, value any) (bool, error) {
	if err := validatePublicStringKey(key); err != nil {
		return false, err
	}
	encoded, err := s.client.encode(value)
	if err != nil {
		return false, err
	}
	response, err := s.commandReply(ctx, "SETNX", key, encoded)
	return responseBool(response, err)
}

// SetEX stores a value that disappears after the given seconds, which must be
// above 0. Use it for caches and sessions.
//
//	err := client.KV().SetEX(ctx, "weather:berlin", 600, "4 degrees, rain")
func (s *KeyValueStore) SetEX(ctx context.Context, key string, seconds int64, value any) error {
	if seconds <= 0 {
		return errors.New("SETEX expiration must be positive")
	}
	if err := validateRelativeExpiryValue("SETEX", seconds, maxRelativeExpirySecsV080); err != nil {
		return err
	}
	if err := validatePublicStringKey(key); err != nil {
		return err
	}
	encoded, err := s.client.encode(value)
	if err != nil {
		return err
	}
	return s.commandStatus(ctx, "SETEX", key, seconds, encoded)
}

// PSetEX is [KeyValueStore.SetEX] with the time to live in milliseconds.
//
//	err := client.KV().PSetEX(ctx, "typing:chat-5:mira", 1_500, "1")
func (s *KeyValueStore) PSetEX(ctx context.Context, key string, milliseconds int64, value any) error {
	if milliseconds <= 0 {
		return errors.New("PSETEX expiration must be positive")
	}
	if err := validateRelativeExpiryValue("PSETEX", milliseconds, maxRelativeExpiryMillisV080); err != nil {
		return err
	}
	if err := validatePublicStringKey(key); err != nil {
		return err
	}
	encoded, err := s.client.encode(value)
	if err != nil {
		return err
	}
	return s.commandStatus(ctx, "PSETEX", key, milliseconds, encoded)
}

// GetRange returns the bytes from start to end, both included and counted from
// 0; negative numbers count from the end. It returns the stored bytes without
// the codec, and an empty value for a missing key. Use it to read the beginning
// of a large value.
//
//	header, err := client.KV().GetRange(ctx, "upload:77", 0, 3)
//	if err != nil {
//		return err
//	}
//	isPDF := string(header.([]byte)) == "%PDF"
//	_ = isPDF
func (s *KeyValueStore) GetRange(ctx context.Context, key string, start, end int64) (any, error) {
	return s.commandReply(ctx, "GETRANGE", key, start, end)
}

// SetRange overwrites part of a value from a byte offset and returns the new
// length. Bytes between the old end and offset become zero. The offset goes
// from 0 to 536,870,911. value is a string or bytes and does not go through the
// codec.
//
//	length, err := client.KV().SetRange(ctx, "upload:77", 4_096, []byte("second block"))
func (s *KeyValueStore) SetRange(ctx context.Context, key string, offset int64, value any) (int64, error) {
	if offset < 0 || offset > maxSetRangeOffset {
		return 0, fmt.Errorf("SETRANGE offset must be between 0 and %d", maxSetRangeOffset)
	}
	if err := validateRawMutationValue("SETRANGE", value); err != nil {
		return 0, err
	}
	response, err := s.commandReply(ctx, "SETRANGE", key, offset, value)
	return keyValueLengthResponse("SETRANGE", response, err)
}

func countPresentInt64(values ...*int64) int {
	count := 0
	for _, value := range values {
		if value != nil {
			count++
		}
	}
	return count
}

func validatePositiveExpiryOptions(command string, values ...*int64) error {
	for _, value := range values {
		if value != nil && *value <= 0 {
			return fmt.Errorf("%s expiration must be positive", command)
		}
	}
	return nil
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func validateRawMutationValue(command string, value any) error {
	switch value.(type) {
	case string, []byte:
		return nil
	}
	valueType := reflect.TypeOf(value)
	if valueType != nil && (valueType.Kind() == reflect.String ||
		(valueType.Kind() == reflect.Slice && valueType.Elem().Kind() == reflect.Uint8)) {
		return nil
	}
	return fmt.Errorf("%s value must be string or []byte, got %T", command, value)
}

// PTTL returns how many milliseconds a key has left, -1 when it never expires,
// and -2 when it does not exist.
//
//	left, err := client.KV().PTTL(ctx, "typing:chat-5:mira")
func (s *KeyValueStore) PTTL(ctx context.Context, key string) (int64, error) {
	value, err := s.commandReply(ctx, "PTTL", key)
	return keyValueTTLResponse("PTTL", value, err)
}

// PExpire is [KeyValueStore.Expire] in milliseconds.
//
//	kept, err := client.KV().PExpire(ctx, "typing:chat-5:mira", 1_500)
func (s *KeyValueStore) PExpire(ctx context.Context, key string, milliseconds int64) (bool, error) {
	value, err := s.commandReply(ctx, "PEXPIRE", key, milliseconds)
	return responseBool(value, err)
}

// ExpireAt removes the key at a time given in seconds since 1970, for example
// at midnight. It returns false when the key is missing; a time in the past
// removes the key at once.
//
//	midnight := time.Now().UTC().Truncate(24 * time.Hour).Add(24 * time.Hour)
//	_, _ = client.KV().Incr(ctx, "signups:today")
//	_, err := client.KV().ExpireAt(ctx, "signups:today", midnight.Unix())
func (s *KeyValueStore) ExpireAt(ctx context.Context, key string, unixSeconds int64) (bool, error) {
	value, err := s.commandReply(ctx, "EXPIREAT", key, unixSeconds)
	return responseBool(value, err)
}

// PExpireAt is [KeyValueStore.ExpireAt] with the time in milliseconds since
// 1970.
//
//	_, err := client.KV().PExpireAt(ctx, "auction:3", time.Now().Add(90*time.Second).UnixMilli())
func (s *KeyValueStore) PExpireAt(ctx context.Context, key string, unixMilliseconds int64) (bool, error) {
	value, err := s.commandReply(ctx, "PEXPIREAT", key, unixMilliseconds)
	return responseBool(value, err)
}

// Persist takes the time to live away, so that the key stays until you remove
// it. It returns false when the key is missing or had no time to live.
//
//	kept, err := client.KV().Persist(ctx, "draft:9") // the user pressed "save"
func (s *KeyValueStore) Persist(ctx context.Context, key string) (bool, error) {
	value, err := s.commandReply(ctx, "PERSIST", key)
	return responseBool(value, err)
}

// ExpireTime returns when a key will expire, in seconds since 1970; -1 when
// never, and -2 when the key does not exist.
//
//	at, err := client.KV().ExpireTime(ctx, "session:42")
//	if err == nil && at > 0 {
//		fmt.Println("signed in until", time.Unix(at, 0))
//	}
func (s *KeyValueStore) ExpireTime(ctx context.Context, key string) (int64, error) {
	value, err := s.commandReply(ctx, "EXPIRETIME", key)
	return keyValueTTLResponse("EXPIRETIME", value, err)
}

// PExpireTime is [KeyValueStore.ExpireTime] in milliseconds since 1970.
//
//	at, err := client.KV().PExpireTime(ctx, "auction:3")
func (s *KeyValueStore) PExpireTime(ctx context.Context, key string) (int64, error) {
	value, err := s.commandReply(ctx, "PEXPIRETIME", key)
	return keyValueTTLResponse("PEXPIRETIME", value, err)
}
