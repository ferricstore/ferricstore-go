package ferricstore

import (
	"context"
	"errors"
)

// ExpireOptions sets a condition for changing a time to live. Set at most one
// field.
//
//	// Extend the session, but never shorten one that lasts longer.
//	changed, err := client.KV().ExpireWithOptions(ctx, "session:42", 1_800, ferricstore.ExpireOptions{GT: true})
type ExpireOptions struct {
	// NX changes only a key that has no time to live yet.
	NX bool
	// XX changes only a key that has a time to live already.
	XX bool
	// GT changes only when the key would live longer than now. A key that never
	// expires stays as it is.
	GT bool
	// LT changes only when the key would live shorter than now. A key that
	// never expires counts as living longest.
	LT bool
}

func (opt ExpireOptions) condition() (string, error) {
	if boolInt(opt.NX)+boolInt(opt.XX)+boolInt(opt.GT)+boolInt(opt.LT) > 1 {
		return "", errors.New("expiration accepts only one of NX, XX, GT, or LT")
	}
	switch {
	case opt.NX:
		return "NX", nil
	case opt.XX:
		return "XX", nil
	case opt.GT:
		return "GT", nil
	case opt.LT:
		return "LT", nil
	default:
		return "", nil
	}
}

// ExpireWithOptions is [KeyValueStore.Expire] under a condition. It returns
// false when the condition did not hold or the key is missing.
//
//	// The first login starts the trial; later ones do not extend it.
//	_, _ = client.KV().SetNX(ctx, "trial:user-7", "1")
//	started, err := client.KV().ExpireWithOptions(ctx, "trial:user-7", 14*24*3600, ferricstore.ExpireOptions{NX: true})
func (s *KeyValueStore) ExpireWithOptions(
	ctx context.Context,
	key string,
	seconds int64,
	opt ExpireOptions,
) (bool, error) {
	return s.expireWithOptions(ctx, "EXPIRE", key, seconds, opt)
}

// PExpireWithOptions is [KeyValueStore.ExpireWithOptions] in milliseconds.
//
//	changed, err := client.KV().PExpireWithOptions(ctx, "typing:chat-5:mira", 1_500, ferricstore.ExpireOptions{XX: true})
func (s *KeyValueStore) PExpireWithOptions(
	ctx context.Context,
	key string,
	milliseconds int64,
	opt ExpireOptions,
) (bool, error) {
	return s.expireWithOptions(ctx, "PEXPIRE", key, milliseconds, opt)
}

// ExpireAtWithOptions is [KeyValueStore.ExpireAt] under a condition; the time
// is in seconds since 1970.
//
//	end := time.Now().Add(time.Hour).Unix()
//	shortened, err := client.KV().ExpireAtWithOptions(ctx, "offer:12", end, ferricstore.ExpireOptions{LT: true})
func (s *KeyValueStore) ExpireAtWithOptions(
	ctx context.Context,
	key string,
	unixSeconds int64,
	opt ExpireOptions,
) (bool, error) {
	return s.expireWithOptions(ctx, "EXPIREAT", key, unixSeconds, opt)
}

// PExpireAtWithOptions is [KeyValueStore.PExpireAt] under a condition; the time
// is in milliseconds since 1970.
//
//	end := time.Now().Add(time.Hour).UnixMilli()
//	// LT: only if that is sooner than the end the offer has now
//	shortened, err := client.KV().PExpireAtWithOptions(ctx, "offer:12", end, ferricstore.ExpireOptions{LT: true})
func (s *KeyValueStore) PExpireAtWithOptions(
	ctx context.Context,
	key string,
	unixMilliseconds int64,
	opt ExpireOptions,
) (bool, error) {
	return s.expireWithOptions(ctx, "PEXPIREAT", key, unixMilliseconds, opt)
}

func (s *KeyValueStore) expireWithOptions(
	ctx context.Context,
	command string,
	key string,
	value int64,
	opt ExpireOptions,
) (bool, error) {
	condition, err := opt.condition()
	if err != nil {
		return false, err
	}
	args := []any{command, key, value}
	if condition != "" {
		args = append(args, condition)
	}
	response, err := s.commandReply(ctx, args...)
	return responseBool(response, err)
}
