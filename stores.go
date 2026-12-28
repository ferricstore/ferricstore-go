package ferricstore

import "context"

// KeyValueStore holds one value under one key: a cached page, a session, a
// counter, a setting. Get it from [Client.KV].
//
//	sessions := client.KV()
//	if err := sessions.SetEX(ctx, "session:42", 1_800, "user-7"); err != nil { // 30 minutes
//		return err
//	}
//	user, err := sessions.Get(ctx, "session:42")
//	if err != nil {
//		return err
//	}
//	if user == nil {
//		return errors.New("the session has ended, sign in again")
//	}
//
// Values go through the codec of the client. The default takes strings and
// bytes only; use [JSONCodec] for maps, structs and numbers. A key is up to
// 65,535 bytes long. A write is stored safely before the call returns.
//
// Legacy command, kept for compatibility: ferricstore2 does not support it.
type KeyValueStore struct{ client *Client }

// keyValueBulkExecutor lets the built-in transports consume typed key slices
// directly. The generic Executor path remains available for custom transports.
type keyValueBulkExecutor interface {
	keyValueMGet(ctx context.Context, keys []string) (any, error)
	keyValueMSet(ctx context.Context, keys []string, values []any) (any, error)
}

// keyValueMSetNXExecutor avoids boxing every string key into an interface on
// transports that can retain typed key slices through wire encoding.
type keyValueMSetNXExecutor interface {
	keyValueMSetNX(ctx context.Context, keys []string, values []any) (any, error)
}

type keyValueDelExecutor interface {
	keyValueDel(ctx context.Context, keys []string) (any, error)
}

type keyValueExistsExecutor interface {
	keyValueExists(ctx context.Context, keys []string) (any, error)
}

// Set stores a value under a key and replaces what was there, together with its
// time to live. Use [KeyValueStore.SetEX] for a value that should expire, and
// [KeyValueStore.SetWithOptions] to keep the time to live or to write only
// under a condition.
//
//	err := client.KV().Set(ctx, "order:1001:status", "paid")
func (s *KeyValueStore) Set(ctx context.Context, key string, value any) error {
	if err := validatePublicV080StringKey(key); err != nil {
		return err
	}
	encoded, err := s.client.encode(value)
	if err != nil {
		return err
	}
	return s.commandStatus(ctx, "SET", key, encoded)
}

// Get returns the value of a key, or nil without an error when the key is
// missing or has expired. With the default codec the value is a []byte.
//
//	status, err := client.KV().Get(ctx, "order:1001:status")
//	if err != nil {
//		return err
//	}
//	if status == nil {
//		return errors.New("no such order")
//	}
//	fmt.Printf("%s\n", status)
//
// A key that holds a hash, a list or another structure also reads as nil here;
// [Client.Type] tells the difference.
func (s *KeyValueStore) Get(ctx context.Context, key string) (any, error) {
	value, err := s.commandReply(ctx, "GET", key)
	if err != nil || value == nil {
		return value, err
	}
	return s.client.codec.Decode(value)
}

// MGet returns the values of many keys in one round trip, in the order of the
// keys, with nil for each missing one.
//
//	keys := []string{"price:book", "price:pen", "price:lamp"}
//	prices, err := client.KV().MGet(ctx, keys...)
//	if err != nil {
//		return err
//	}
//	for index, price := range prices {
//		if price == nil {
//			fmt.Println(keys[index], "has no price")
//		}
//	}
//
// On a cluster the keys may live on different shards; the answer is then not
// one moment in time.
func (s *KeyValueStore) MGet(ctx context.Context, keys ...string) ([]any, error) {
	if len(keys) == 0 {
		return []any{}, nil
	}
	if err := validatePublicStringKeys(keys); err != nil {
		return nil, err
	}
	var value any
	var err error
	if bulk, ok := s.client.exec.(keyValueBulkExecutor); ok {
		value, err = s.commandReplyDirect(ctx, func() (any, error) {
			return bulk.keyValueMGet(ctx, keys)
		}, func() []any {
			args := make([]any, 1, len(keys)+1)
			args[0] = "MGET"
			for _, key := range keys {
				args = append(args, key)
			}
			return args
		})
	} else {
		args := make([]any, 1, len(keys)+1)
		args[0] = "MGET"
		for _, key := range keys {
			args = append(args, key)
		}
		value, err = s.commandReply(ctx, args...)
	}
	if err != nil {
		return nil, err
	}
	items, err := exactArrayItems(value, nil, len(keys), "MGET")
	if err != nil {
		return nil, err
	}
	out := make([]any, 0, len(items))
	for _, item := range items {
		decoded, err := decodeValue(s.client.codec, item)
		if err != nil {
			return nil, err
		}
		out = append(out, decoded)
	}
	return out, nil
}

// Del removes keys and returns how many existed. It works for keys of every
// type, like [Client.Delete].
//
//	removed, err := client.KV().Del(ctx, "session:42")
//	if err == nil && removed == 0 {
//		fmt.Println("the user was signed out already")
//	}
func (s *KeyValueStore) Del(ctx context.Context, keys ...string) (int64, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	if err := validatePublicStringKeys(keys); err != nil {
		return 0, err
	}
	if direct, ok := s.client.exec.(keyValueDelExecutor); ok {
		value, err := s.commandReplyDirect(ctx, func() (any, error) {
			return direct.keyValueDel(ctx, keys)
		}, func() []any {
			return keyListCommandArgs("DEL", keys)
		})
		return keyValueCountResponse("DEL", len(keys), value, err)
	}
	args := keyListCommandArgs("DEL", keys)
	value, err := s.commandReply(ctx, args...)
	return keyValueCountResponse("DEL", len(keys), value, err)
}

// Exists counts how many of the keys exist, of any type. A key given twice
// counts twice, and no keys give 0.
//
//	found, err := client.KV().Exists(ctx, "invoice:2026-12")
//	if err != nil {
//		return err
//	}
//	if found == 1 {
//		fmt.Println("this month is billed")
//	}
func (s *KeyValueStore) Exists(ctx context.Context, keys ...string) (int64, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	if err := validatePublicStringKeys(keys); err != nil {
		return 0, err
	}
	if direct, ok := s.client.exec.(keyValueExistsExecutor); ok {
		value, err := s.commandReplyDirect(ctx, func() (any, error) {
			return direct.keyValueExists(ctx, keys)
		}, func() []any {
			return keyListCommandArgs("EXISTS", keys)
		})
		return keyValueCountResponse("EXISTS", len(keys), value, err)
	}
	args := keyListCommandArgs("EXISTS", keys)
	value, err := s.commandReply(ctx, args...)
	return keyValueCountResponse("EXISTS", len(keys), value, err)
}

func keyListCommandArgs(command string, keys []string) []any {
	args := make([]any, 1, len(keys)+1)
	args[0] = command
	for _, key := range keys {
		args = append(args, key)
	}
	return args
}

// Incr adds 1 to a number and returns the new number, in one step that
// concurrent callers cannot disturb. A missing key counts as 0. A value that is
// not a whole number is an error.
//
//	number, err := client.KV().Incr(ctx, "next-invoice")
//	if err != nil {
//		return err
//	}
//	invoice := fmt.Sprintf("INV-%06d", number)
//	_ = invoice
//
// After a timeout the number may have gone up; see [RequestDelivery].
func (s *KeyValueStore) Incr(ctx context.Context, key string) (int64, error) {
	value, err := s.commandReply(ctx, "INCR", key)
	return responseInt64(value, err)
}

// Decr subtracts 1 from a number and returns the new number, which can go below
// 0. A missing key counts as 0.
//
//	left, err := client.KV().Decr(ctx, "stock:lamp")
//	if err != nil {
//		return err
//	}
//	if left < 0 {
//		_, err = client.KV().Incr(ctx, "stock:lamp") // sold out: put it back
//	}
func (s *KeyValueStore) Decr(ctx context.Context, key string) (int64, error) {
	value, err := s.commandReply(ctx, "DECR", key)
	return responseInt64(value, err)
}

// Expire removes the key after the given seconds, counted from now. It replaces
// an earlier time to live and works for keys of every type. It returns false
// when the key is missing. 0 or less removes the key at once.
//
//	_, _ = client.Hash().Set(ctx, "cart:17", "book", "2")
//	kept, err := client.KV().Expire(ctx, "cart:17", 7*24*3600) // forget carts after a week
func (s *KeyValueStore) Expire(ctx context.Context, key string, seconds int64) (bool, error) {
	value, err := s.commandReply(ctx, "EXPIRE", key, seconds)
	return responseBool(value, err)
}

// TTL returns how many seconds a key has left, -1 when it never expires, and -2
// when it does not exist.
//
//	seconds, err := client.KV().TTL(ctx, "session:42")
//	if err != nil {
//		return err
//	}
//	if seconds >= 0 && seconds < 300 {
//		_, err = client.KV().Expire(ctx, "session:42", 1_800) // still active: extend it
//	}
func (s *KeyValueStore) TTL(ctx context.Context, key string) (int64, error) {
	value, err := s.commandReply(ctx, "TTL", key)
	return keyValueTTLResponse("TTL", value, err)
}

// HashStore keeps named fields under one key, such as a user profile or a cart,
// so that one field can change without reading and writing the rest. Get it
// from [Client.Hash].
//
//	cart := client.Hash()
//	if _, err := cart.IncrBy(ctx, "cart:17", "book", 1); err != nil {
//		return err
//	}
//	items, err := cart.GetAll(ctx, "cart:17")
//	if err != nil {
//		return err
//	}
//	fmt.Println(len(items), "different items")
//
// Values go through the codec of the client; field names do not. Legacy
// command, kept for compatibility: ferricstore2 does not support it.
type HashStore struct{ client *Client }

// Set writes one field and returns 1 when the field is new and 0 when it was
// replaced. The key is created when needed.
//
//	_, err := client.Hash().Set(ctx, "user:7", "email", "mira@example.com")
func (s *HashStore) Set(ctx context.Context, key, field string, value any) (int64, error) {
	encoded, err := s.client.encode(value)
	if err != nil {
		return 0, err
	}
	response, err := s.client.typedReply(ctx, "HSET", key, field, encoded)
	return boundedCountResponse("HSET", 1, response, err)
}

// Get returns one field, or nil when the field or the key is missing.
//
//	email, err := client.Hash().Get(ctx, "user:7", "email")
//	if err != nil {
//		return err
//	}
//	if email == nil {
//		return errors.New("no e-mail address")
//	}
func (s *HashStore) Get(ctx context.Context, key, field string) (any, error) {
	value, err := s.client.typedReply(ctx, "HGET", key, field)
	if err != nil || value == nil {
		return value, err
	}
	return s.client.codec.Decode(value)
}

// GetAll returns every field, and an empty map when the key is missing. For a
// hash with thousands of fields use [HashStore.Scan].
//
//	profile, err := client.Hash().GetAll(ctx, "user:7")
//	if err != nil {
//		return err
//	}
//	if len(profile) == 0 {
//		return errors.New("no such user")
//	}
//	fmt.Printf("%s\n", profile["email"])
func (s *HashStore) GetAll(ctx context.Context, key string) (map[string]any, error) {
	value, err := s.client.typedReply(ctx, "HGETALL", key)
	if err != nil {
		return nil, err
	}
	raw, err := nativeMap(value)
	if err != nil {
		return nil, err
	}
	out := make(map[string]any, len(raw))
	for field, item := range raw {
		decoded, err := s.client.codec.Decode(item)
		if err != nil {
			return nil, err
		}
		out[field] = decoded
	}
	return out, nil
}

// Del removes fields and returns how many existed. The key disappears with its
// last field.
//
//	removed, err := client.Hash().Del(ctx, "cart:17", "book", "pen")
func (s *HashStore) Del(ctx context.Context, key string, fields ...string) (int64, error) {
	if len(fields) == 0 {
		return 0, nil
	}
	args := make([]any, 2, len(fields)+2)
	args[0], args[1] = "HDEL", key
	for _, field := range fields {
		args = append(args, field)
	}
	value, err := s.client.typedReply(ctx, args...)
	return boundedCountResponse("HDEL", len(fields), value, err)
}

// ListStore keeps values in order and adds or takes them at both ends: the
// latest messages of a chat, or a simple buffer. Get it from
// [Client.ListStore].
//
//	chat := client.ListStore()
//	if _, err := chat.LPush(ctx, "chat:5", "See you at eight"); err != nil {
//		return err
//	}
//	if err := chat.Trim(ctx, "chat:5", 0, 99); err != nil { // keep the latest hundred
//		return err
//	}
//	latest, err := chat.Range(ctx, "chat:5", 0, 9)
//
// A value that a consumer has taken is gone when the consumer crashes. For work
// that must be finished use a [Queue] instead.
//
// Values go through the codec of the client. Legacy command, kept for
// compatibility: ferricstore2 does not support it.
type ListStore struct{ client *Client }

// LPush adds values at the front and returns the new length. With several
// values the last one ends up first.
//
//	length, err := client.ListStore().LPush(ctx, "chat:5", "Hello")
func (s *ListStore) LPush(ctx context.Context, key string, values ...any) (int64, error) {
	return s.push(ctx, "LPUSH", key, values...)
}

// RPush adds values at the end, in the order given, and returns the new length.
//
//	length, err := client.ListStore().RPush(ctx, "to-print", "label-1", "label-2")
func (s *ListStore) RPush(ctx context.Context, key string, values ...any) (int64, error) {
	return s.push(ctx, "RPUSH", key, values...)
}

func (s *ListStore) push(ctx context.Context, command, key string, values ...any) (int64, error) {
	if len(values) == 0 {
		return 0, nil
	}
	args := []any{command, key}
	for _, value := range values {
		encoded, err := s.client.encode(value)
		if err != nil {
			return 0, err
		}
		args = append(args, encoded)
	}
	response, err := s.client.typedReply(ctx, args...)
	return nonNegativeInt64Response(command, response, err)
}

// LPop takes the first value, or returns nil when the list is empty or missing.
//
//	label, err := client.ListStore().LPop(ctx, "to-print")
//	if err == nil && label == nil {
//		fmt.Println("nothing to print")
//	}
func (s *ListStore) LPop(ctx context.Context, key string) (any, error) {
	return s.pop(ctx, "LPOP", key)
}

// RPop takes the last value, or returns nil when the list is empty or missing.
//
//	undone, err := client.ListStore().RPop(ctx, "edits:doc-3") // undo the latest edit
func (s *ListStore) RPop(ctx context.Context, key string) (any, error) {
	return s.pop(ctx, "RPOP", key)
}

func (s *ListStore) pop(ctx context.Context, command, key string) (any, error) {
	value, err := s.client.typedReply(ctx, command, key)
	if err != nil || value == nil {
		return value, err
	}
	return s.client.codec.Decode(value)
}

// Range returns the values from start to stop, both included and counted from
// 0; negative numbers count from the end, so 0 and -1 mean the whole list. A
// missing list is empty.
//
//	latest, err := client.ListStore().Range(ctx, "chat:5", 0, 9) // the first ten
func (s *ListStore) Range(ctx context.Context, key string, start, stop int64) ([]any, error) {
	value, err := s.client.typedReply(ctx, "LRANGE", key, start, stop)
	return decodeArray(s.client.codec, value, err)
}

// SetStore keeps different values without an order: tags, or the users who saw
// a message. Get it from [Client.SetStore].
//
//	tags := client.SetStore()
//	if _, err := tags.Add(ctx, "tags:post-9", "go", "queues"); err != nil {
//		return err
//	}
//	tagged, err := tags.IsMember(ctx, "tags:post-9", "go") // true
//
// Members go through the codec of the client, and two are the same when their
// stored bytes are. Legacy command, kept for compatibility: ferricstore2 does
// not support it.
type SetStore struct{ client *Client }

// Add puts members into the set and returns how many are new.
//
//	added, err := client.SetStore().Add(ctx, "voted:poll-3", "user-7")
//	if err == nil && added == 0 {
//		return errors.New("you have voted already")
//	}
func (s *SetStore) Add(ctx context.Context, key string, members ...any) (int64, error) {
	if len(members) == 0 {
		return 0, nil
	}
	args := make([]any, 2, len(members)+2)
	args[0], args[1] = "SADD", key
	for _, member := range members {
		encoded, err := s.client.encode(member)
		if err != nil {
			return 0, err
		}
		args = append(args, encoded)
	}
	value, err := s.client.typedReply(ctx, args...)
	return boundedCountResponse("SADD", len(members), value, err)
}

// Members returns all members in no particular order; none when the set is
// missing. Use [SetStore.Scan] for a large set.
//
//	tags, err := client.SetStore().Members(ctx, "tags:post-9")
func (s *SetStore) Members(ctx context.Context, key string) ([]any, error) {
	value, err := s.client.typedReply(ctx, "SMEMBERS", key)
	return decodeArray(s.client.codec, value, err)
}

// Remove takes members out and returns how many were there.
//
//	removed, err := client.SetStore().Remove(ctx, "tags:post-9", "draft")
func (s *SetStore) Remove(ctx context.Context, key string, members ...any) (int64, error) {
	if len(members) == 0 {
		return 0, nil
	}
	args := make([]any, 2, len(members)+2)
	args[0], args[1] = "SREM", key
	for _, member := range members {
		encoded, err := s.client.encode(member)
		if err != nil {
			return 0, err
		}
		args = append(args, encoded)
	}
	value, err := s.client.typedReply(ctx, args...)
	return boundedCountResponse("SREM", len(members), value, err)
}

// ZAddMember is a member of a sorted set with its score.
type ZAddMember struct {
	// Score decides the position; the lowest comes first.
	Score float64
	// Member is the value itself. It goes through the codec of the client.
	Member any
}

// SortedSetStore keeps members in the order of a score: a leaderboard, or
// things to do sorted by time. Get it from [Client.SortedSet].
//
//	board := client.SortedSet()
//	if _, err := board.IncrBy(ctx, "board:december", 50, "mira"); err != nil {
//		return err
//	}
//	top, err := board.RevRange(ctx, "board:december", 0, 9) // the ten best
//
// Members with the same score are sorted by name. For work that is due at a
// time use a Flow with a run time instead. Legacy command, kept for
// compatibility: ferricstore2 does not support it.
type SortedSetStore struct{ client *Client }

// Add sets the scores of members and returns how many are new. A member that
// exists gets the new score.
//
//	_, err := client.SortedSet().Add(ctx, "board:december",
//		ferricstore.ZAddMember{Score: 120, Member: "mira"},
//		ferricstore.ZAddMember{Score: 95, Member: "tom"},
//	)
func (s *SortedSetStore) Add(ctx context.Context, key string, members ...ZAddMember) (int64, error) {
	if len(members) == 0 {
		return 0, nil
	}
	if err := validateZAddMembers(members); err != nil {
		return 0, err
	}
	args := make([]any, 2, len(members)*2+2)
	args[0], args[1] = "ZADD", key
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

// Range returns the members from position start to stop, lowest score first,
// both included and counted from 0; negative numbers count from the end.
//
//	last, err := client.SortedSet().Range(ctx, "board:december", 0, 2) // the three lowest scores
func (s *SortedSetStore) Range(ctx context.Context, key string, start, stop int64) ([]any, error) {
	value, err := s.client.typedReply(ctx, "ZRANGE", key, start, stop)
	return decodeArray(s.client.codec, value, err)
}
