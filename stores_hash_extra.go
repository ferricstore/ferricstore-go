package ferricstore

import (
	"context"
	"errors"
)

// MGet returns several fields in the order you name them, with nil for each
// missing one.
//
//	values, err := client.Hash().MGet(ctx, "user:7", "name", "email")
//	if err != nil {
//		return err
//	}
//	name, email := values[0], values[1]
//	_, _ = name, email
func (s *HashStore) MGet(ctx context.Context, key string, fields ...string) ([]any, error) {
	if len(fields) == 0 {
		return nil, nil
	}
	args := make([]any, 2, len(fields)+2)
	args[0], args[1] = "HMGET", key
	for _, field := range fields {
		args = append(args, field)
	}
	value, err := s.client.typedReply(ctx, args...)
	return decodeArrayExact(s.client.codec, value, err, len(fields), "HMGET")
}

// Exists says whether a field exists, also when its value is empty.
//
//	optedOut, err := client.Hash().Exists(ctx, "user:7", "no-newsletter")
func (s *HashStore) Exists(ctx context.Context, key, field string) (bool, error) {
	value, err := s.client.typedReply(ctx, "HEXISTS", key, field)
	return responseBool(value, err)
}

// Keys returns the names of all fields, in no particular order; none when the
// key is missing.
//
//	items, err := client.Hash().Keys(ctx, "cart:17")
func (s *HashStore) Keys(ctx context.Context, key string) ([]string, error) {
	value, err := s.client.typedReply(ctx, "HKEYS", key)
	return stringArray(value, err)
}

// Values returns the values of all fields without their names.
//
//	quantities, err := client.Hash().Values(ctx, "cart:17")
func (s *HashStore) Values(ctx context.Context, key string) ([]any, error) {
	value, err := s.client.typedReply(ctx, "HVALS", key)
	return decodeArray(s.client.codec, value, err)
}

// Len returns the number of fields, and 0 for a missing key.
//
//	different, err := client.Hash().Len(ctx, "cart:17")
//	if err == nil && different == 0 {
//		fmt.Println("the cart is empty")
//	}
func (s *HashStore) Len(ctx context.Context, key string) (int64, error) {
	value, err := s.client.typedReply(ctx, "HLEN", key)
	return nonNegativeInt64Response("HLEN", value, err)
}

// IncrBy adds a whole number to a field and returns the new value. A missing
// field counts as 0.
//
//	quantity, err := client.Hash().IncrBy(ctx, "cart:17", "book", 1)
func (s *HashStore) IncrBy(ctx context.Context, key, field string, increment int64) (int64, error) {
	value, err := s.client.typedReply(ctx, "HINCRBY", key, field, increment)
	return responseInt64(value, err)
}

// IncrByFloat adds a number with a fraction to a field and returns the new
// value.
//
//	hours, err := client.Hash().IncrByFloat(ctx, "usage:acme", "gpu-hours", 0.25)
func (s *HashStore) IncrByFloat(ctx context.Context, key, field string, increment float64) (float64, error) {
	if err := validateFiniteFloat("HINCRBYFLOAT", increment); err != nil {
		return 0, err
	}
	value, err := s.client.typedReply(ctx, "HINCRBYFLOAT", key, field, increment)
	return responseFloat64(value, err)
}

// SetNX writes a field only when it does not exist, and says whether it did.
//
//	first, err := client.Hash().SetNX(ctx, "order:1001:log", "paid-at", "2026-12-25T10:00:00Z")
//	if err == nil && !first {
//		fmt.Println("the order was paid before")
//	}
func (s *HashStore) SetNX(ctx context.Context, key, field string, value any) (bool, error) {
	encoded, err := s.client.encode(value)
	if err != nil {
		return false, err
	}
	response, err := s.client.typedReply(ctx, "HSETNX", key, field, encoded)
	return responseBool(response, err)
}

// StrLen returns the length of a field's stored value in bytes, and 0 when it
// is missing.
//
//	size, err := client.Hash().StrLen(ctx, "user:7", "avatar")
func (s *HashStore) StrLen(ctx context.Context, key, field string) (int64, error) {
	value, err := s.client.typedReply(ctx, "HSTRLEN", key, field)
	return nonNegativeInt64Response("HSTRLEN", value, err)
}

// RandField returns field names picked at random. A nil count returns one name;
// a count above 0 that many different ones; a count below 0 that many with
// repeats, down to -10,000. withValues adds the value after each name and needs
// a count.
//
//	three := 3
//	picked, err := client.Hash().RandField(ctx, "prizes", &three, false)
func (s *HashStore) RandField(ctx context.Context, key string, count *int, withValues bool) (any, error) {
	if err := validateRandomReplacementCount("HRANDFIELD", count); err != nil {
		return nil, err
	}
	if withValues && count == nil {
		return nil, errors.New("HRANDFIELD WITHVALUES requires count")
	}
	args := []any{"HRANDFIELD", key}
	if count != nil {
		args = append(args, *count)
	}
	if withValues {
		args = append(args, "WITHVALUES")
	}
	value, err := s.client.typedReply(ctx, args...)
	return decodeHashRandomField(s.client.codec, value, err, count, withValues)
}

// Scan starts to walk over the fields of a large hash in small steps. match
// limits the names, for example "sku-*", and is empty for all; count is about
// how many fields one step returns, and nil takes the server's default. The
// reply holds the next cursor and then name, value, name, value; the values are
// stored bytes, without the codec.
//
//	reply, err := client.Hash().Scan(ctx, "stock", 0, "sku-*", nil)
//	if err != nil {
//		return err
//	}
//	step := reply.([]any)
//	fmt.Println(len(step[1].([]any))/2, "fields in this step")
//
// Continue with [HashStore.ScanCursor].
func (s *HashStore) Scan(ctx context.Context, key string, cursor int64, match string, count *int) (any, error) {
	return s.scanCursor(ctx, key, cursor, match, count)
}

// ScanCursor continues [HashStore.Scan] with the cursor of the previous step.
// The walk is over when the cursor is "0".
//
//	var cursor any = "0"
//	for {
//		reply, err := client.Hash().ScanCursor(ctx, "stock", cursor, "", nil)
//		if err != nil {
//			return err
//		}
//		step := reply.([]any)
//		pairs := step[1].([]any)
//		for index := 0; index+1 < len(pairs); index += 2 {
//			fmt.Printf("%s: %s\n", pairs[index], pairs[index+1])
//		}
//		cursor = step[0]
//		if string(cursor.([]byte)) == "0" {
//			break
//		}
//	}
func (s *HashStore) ScanCursor(ctx context.Context, key string, cursor any, match string, count *int) (any, error) {
	return s.scanCursor(ctx, key, cursor, match, count)
}

func (s *HashStore) scanCursor(ctx context.Context, key string, cursor any, match string, count *int) (any, error) {
	normalizedCursor, err := normalizeScanCursor(cursor, true)
	if err != nil {
		return nil, err
	}
	if err := validateScanCount(count); err != nil {
		return nil, err
	}
	args := []any{"HSCAN", key, normalizedCursor}
	if match != "" {
		args = append(args, "MATCH", match)
	}
	appendScanCount(&args, count)
	value, err := s.client.typedReply(ctx, args...)
	return decodeCollectionScan(s.client.codec, value, err, hashCollectionScan, "HSCAN")
}

// GetDel returns fields and removes them in one step, with nil for each missing
// one, so that two callers cannot both take a value.
//
//	values, err := client.Hash().GetDel(ctx, "invites", "mira@example.com")
//	if err == nil && values[0] == nil {
//		return errors.New("this invitation was used")
//	}
func (s *HashStore) GetDel(ctx context.Context, key string, fields ...string) ([]any, error) {
	if len(fields) == 0 {
		return nil, nil
	}
	args := []any{"HGETDEL", key, "FIELDS", len(fields)}
	for _, field := range fields {
		args = append(args, field)
	}
	value, err := s.client.typedReply(ctx, args...)
	return decodeArrayExact(s.client.codec, value, err, len(fields), "HGETDEL")
}

// HashGetEXOptions says what [HashStore.GetEX] does to the time to live of the
// fields. Set exactly one, or none to leave it alone.
//
//	hour := int64(3_600)
//	values, err := client.Hash().GetEX(ctx, "tokens:user-7", []string{"mail", "calendar"},
//		ferricstore.HashGetEXOptions{EXSeconds: &hour})
type HashGetEXOptions struct {
	// EXSeconds lets the fields live for this many seconds from now.
	EXSeconds *int64
	// PXMilliseconds lets the fields live for this many milliseconds from now.
	PXMilliseconds *int64
	// EXATSeconds removes the fields at this time, in seconds since 1970.
	EXATSeconds *int64
	// PXATMillis removes the fields at this time, in milliseconds since 1970.
	PXATMillis *int64
	// Persist takes the time to live of the fields away.
	Persist bool
}

// GetEX returns fields and sets their time to live in the same step, with nil
// for each missing field.
//
//	hour := int64(3_600)
//	values, err := client.Hash().GetEX(ctx, "tokens:user-7", []string{"mail"},
//		ferricstore.HashGetEXOptions{EXSeconds: &hour})
func (s *HashStore) GetEX(ctx context.Context, key string, fields []string, opt HashGetEXOptions) ([]any, error) {
	if countPresentInt64(opt.EXSeconds, opt.PXMilliseconds, opt.EXATSeconds, opt.PXATMillis)+boolInt(opt.Persist) > 1 {
		return nil, errors.New("HGETEX accepts only one expiration or PERSIST option")
	}
	if err := validatePositiveExpiryOptions("HGETEX", opt.EXSeconds, opt.PXMilliseconds, opt.EXATSeconds, opt.PXATMillis); err != nil {
		return nil, err
	}
	if err := validateExpiryOptionBounds("HGETEX", opt.EXSeconds, opt.PXMilliseconds, opt.EXATSeconds, opt.PXATMillis); err != nil {
		return nil, err
	}
	if len(fields) == 0 {
		return nil, nil
	}
	args := []any{"HGETEX", key}
	appendInt64Ptr(&args, "EX", opt.EXSeconds)
	appendInt64Ptr(&args, "PX", opt.PXMilliseconds)
	appendInt64Ptr(&args, "EXAT", opt.EXATSeconds)
	appendInt64Ptr(&args, "PXAT", opt.PXATMillis)
	if opt.Persist {
		args = append(args, "PERSIST")
	}
	args = append(args, "FIELDS", len(fields))
	for _, field := range fields {
		args = append(args, field)
	}
	value, err := s.client.typedReply(ctx, args...)
	return decodeArrayExact(s.client.codec, value, err, len(fields), "HGETEX")
}

// HashSetEXOptions sets the time to live for [HashStore.SetEX]. EXSeconds is
// required and is the only field the server supports; every other field makes
// the call fail before it is sent.
//
//	hour := int64(3_600)
//	_, err := client.Hash().SetEX(ctx, "tokens:user-7", map[string]any{"mail": "tok-1"},
//		ferricstore.HashSetEXOptions{EXSeconds: &hour})
type HashSetEXOptions struct {
	// EXSeconds lets the fields live for this many seconds. It is required.
	EXSeconds *int64
	// PXMilliseconds is not supported by the server; setting it is an error.
	PXMilliseconds *int64
	// EXATSeconds is not supported by the server; setting it is an error.
	EXATSeconds *int64
	// PXATMillis is not supported by the server; setting it is an error.
	PXATMillis *int64
	// KeepTTL is not supported by the server; setting it is an error.
	KeepTTL bool
	// FNXX is not supported by the server; setting it is an error.
	FNXX bool
	// FXX is not supported by the server; setting it is an error.
	FXX bool
}

// SetEX writes fields that expire on their own, while the rest of the hash
// stays. Use it for access tokens of one user that end at different times.
//
//	hour := int64(3_600)
//	stored, err := client.Hash().SetEX(ctx, "tokens:user-7", map[string]any{
//		"mail":     "tok-1",
//		"calendar": "tok-2",
//	}, ferricstore.HashSetEXOptions{EXSeconds: &hour})
func (s *HashStore) SetEX(ctx context.Context, key string, values map[string]any, opt HashSetEXOptions) (bool, error) {
	if opt.EXSeconds == nil {
		return false, errors.New("HSETEX requires EXSeconds")
	}
	if opt.PXMilliseconds != nil || opt.EXATSeconds != nil || opt.PXATMillis != nil || opt.KeepTTL || opt.FNXX || opt.FXX {
		return false, errors.New("HSETEX only supports EXSeconds")
	}
	if err := validatePositiveExpiryOptions("HSETEX", opt.EXSeconds); err != nil {
		return false, err
	}
	if err := validateExpiryOptionBounds("HSETEX", opt.EXSeconds, nil, nil, nil); err != nil {
		return false, err
	}
	if len(values) == 0 {
		return false, errors.New("HSETEX requires at least one field/value pair")
	}
	args := []any{"HSETEX", key, *opt.EXSeconds}
	for _, field := range sortedKeys(values) {
		encoded, err := s.client.encode(values[field])
		if err != nil {
			return false, err
		}
		args = append(args, field, encoded)
	}
	response, err := s.client.typedReply(ctx, args...)
	if err != nil {
		return false, err
	}
	if _, intErr := responseInt64(response, nil); intErr == nil {
		_, err := boundedCountResponse("HSETEX", len(values), response, nil)
		return err == nil, err
	}
	return responseBool(response, nil)
}

// Expire gives fields a time to live in seconds. It returns a list with one
// number for each field: 1 when set, -2 when the field is missing. To expire
// the whole hash use [KeyValueStore.Expire].
//
//	results, err := client.Hash().Expire(ctx, "tokens:user-7", 600, "mail", "chat")
//	if err != nil {
//		return err
//	}
//	fmt.Println(results) // [1 -2] when there is no field "chat"
func (s *HashStore) Expire(ctx context.Context, key string, seconds int64, fields ...string) (any, error) {
	if seconds <= 0 {
		return nil, errors.New("HEXPIRE expiration must be positive")
	}
	if err := validateHashFieldArgs("HEXPIRE", fields); err != nil {
		return nil, err
	}
	args := []any{"HEXPIRE", key, seconds, "FIELDS", len(fields)}
	for _, field := range fields {
		args = append(args, field)
	}
	value, err := s.client.typedReply(ctx, args...)
	return hashFieldIntegerResponse("HEXPIRE", value, err, len(fields), hashFieldExpiryResult)
}

// PExpire is [HashStore.Expire] in milliseconds.
//
//	results, err := client.Hash().PExpire(ctx, "tokens:user-7", 1_500, "mail")
func (s *HashStore) PExpire(ctx context.Context, key string, milliseconds int64, fields ...string) (any, error) {
	if milliseconds <= 0 {
		return nil, errors.New("HPEXPIRE expiration must be positive")
	}
	if err := validateHashFieldArgs("HPEXPIRE", fields); err != nil {
		return nil, err
	}
	args := []any{"HPEXPIRE", key, milliseconds, "FIELDS", len(fields)}
	for _, field := range fields {
		args = append(args, field)
	}
	value, err := s.client.typedReply(ctx, args...)
	return hashFieldIntegerResponse("HPEXPIRE", value, err, len(fields), hashFieldExpiryResult)
}

// TTL returns a list with the seconds each field has left: -1 for a field that
// never expires, -2 for a missing one.
//
//	left, err := client.Hash().TTL(ctx, "tokens:user-7", "mail")
//	if err != nil {
//		return err
//	}
//	if left.([]any)[0].(int64) < 60 {
//		fmt.Println("get a new token")
//	}
func (s *HashStore) TTL(ctx context.Context, key string, fields ...string) (any, error) {
	if err := validateHashFieldArgs("HTTL", fields); err != nil {
		return nil, err
	}
	args := []any{"HTTL", key, "FIELDS", len(fields)}
	for _, field := range fields {
		args = append(args, field)
	}
	value, err := s.client.typedReply(ctx, args...)
	return hashFieldIntegerResponse("HTTL", value, err, len(fields), hashFieldTTLResult)
}

// PTTL is [HashStore.TTL] in milliseconds.
//
//	left, err := client.Hash().PTTL(ctx, "tokens:user-7", "mail")
func (s *HashStore) PTTL(ctx context.Context, key string, fields ...string) (any, error) {
	if err := validateHashFieldArgs("HPTTL", fields); err != nil {
		return nil, err
	}
	args := []any{"HPTTL", key, "FIELDS", len(fields)}
	for _, field := range fields {
		args = append(args, field)
	}
	value, err := s.client.typedReply(ctx, args...)
	return hashFieldIntegerResponse("HPTTL", value, err, len(fields), hashFieldTTLResult)
}

// ExpireTime returns a list with the time each field expires, in seconds since
// 1970; -1 for never and -2 for a missing field.
//
//	times, err := client.Hash().ExpireTime(ctx, "tokens:user-7", "mail")
func (s *HashStore) ExpireTime(ctx context.Context, key string, fields ...string) (any, error) {
	if err := validateHashFieldArgs("HEXPIRETIME", fields); err != nil {
		return nil, err
	}
	args := []any{"HEXPIRETIME", key, "FIELDS", len(fields)}
	for _, field := range fields {
		args = append(args, field)
	}
	value, err := s.client.typedReply(ctx, args...)
	return hashFieldIntegerResponse("HEXPIRETIME", value, err, len(fields), hashFieldTTLResult)
}

// PExpireTime always fails, because the server has no such command. Use
// [HashStore.ExpireTime], or [HashStore.PTTL] and the clock.
//
//	left, err := client.Hash().PTTL(ctx, "tokens:user-7", "mail") // instead
func (s *HashStore) PExpireTime(_ context.Context, _ string, _ ...string) (any, error) {
	return nil, errors.New("HPEXPIRETIME is unsupported by FerricStore 0.8")
}

// Persist takes the time to live of fields away. It returns a list with one
// number for each: 1 when done, -1 when the field had none, -2 when it is
// missing.
//
//	results, err := client.Hash().Persist(ctx, "tokens:user-7", "mail")
func (s *HashStore) Persist(ctx context.Context, key string, fields ...string) (any, error) {
	if err := validateHashFieldArgs("HPERSIST", fields); err != nil {
		return nil, err
	}
	args := []any{"HPERSIST", key, "FIELDS", len(fields)}
	for _, field := range fields {
		args = append(args, field)
	}
	value, err := s.client.typedReply(ctx, args...)
	return hashFieldIntegerResponse("HPERSIST", value, err, len(fields), hashFieldPersistResult)
}
