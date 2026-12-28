package ferricstore

import (
	"context"
	"errors"
	"fmt"
)

// SlowLogGet returns the commands that took longest, newest first, each as [id,
// time, duration, command] with both times in microseconds. count limits how
// many, and nil takes the server's default. What counts as slow is the setting
// "slowlog-log-slower-than". Legacy command, kept for compatibility:
// ferricstore2 does not support it.
//
//	count := 10
//	entries, err := client.SlowLogGet(ctx, &count)
//	if err != nil {
//		return err
//	}
//	for _, entry := range entries.([]any) {
//		fields := entry.([]any)
//		fmt.Printf("%d microseconds: %s\n", fields[2], fields[3])
//	}
func (c *Client) SlowLogGet(ctx context.Context, count *int) (any, error) {
	if count != nil && *count < 0 {
		return nil, errors.New("SLOWLOG GET count must be non-negative")
	}
	args := []any{"SLOWLOG", "GET"}
	if count != nil {
		args = append(args, *count)
	}
	return c.typedReply(ctx, args...)
}

// SlowLogLen returns how many entries the slow log holds. Legacy command, kept
// for compatibility: ferricstore2 does not support it.
//
//	count, err := client.SlowLogLen(ctx)
func (c *Client) SlowLogLen(ctx context.Context) (int64, error) {
	value, err := c.typedReply(ctx, "SLOWLOG", "LEN")
	return nonNegativeInt64Response("SLOWLOG LEN", value, err)
}

// SlowLogReset empties the slow log, so that the next look shows only new
// entries. Legacy command, kept for compatibility: ferricstore2 does not
// support it.
//
//	if err := client.SlowLogReset(ctx); err != nil {
//		return err
//	}
//	// run the slow page again, then look at client.SlowLogGet
func (c *Client) SlowLogReset(ctx context.Context) error {
	return c.typedStatus(ctx, "SLOWLOG", "RESET")
}

// Select always fails, because the server has one database. It exists for
// programs ported from Redis.
//
//	err := client.Select(ctx, 1) // SELECT not supported
//	_, _ = client.KV().Get(ctx, "staging:order:1001")
//	_ = err
func (c *Client) Select(ctx context.Context, db int) error {
	if db < 0 {
		return errors.New("database index must be non-negative")
	}
	return c.typedStatus(ctx, "SELECT", db)
}

// Wait asks for copies of a write, as in Redis. ferricstore2 answers a write
// only after it is stored safely, so there is nothing to wait for. Legacy
// command, kept for compatibility: ferricstore2 does not support it.
//
//	replicas, err := client.Wait(ctx, 1, 100) // 0
func (c *Client) Wait(ctx context.Context, replicas, timeoutMS int64) (int64, error) {
	if replicas < 0 {
		return 0, errors.New("WAIT replicas must be non-negative")
	}
	if timeoutMS < 0 {
		return 0, errors.New("WAIT timeout milliseconds must be non-negative")
	}
	value, err := c.typedReply(ctx, "WAIT", replicas, timeoutMS)
	return nonNegativeInt64Response("WAIT", value, err)
}

// WaitAOF always returns [0, 0]; see [Client.Wait] for the reason.
//
//	reply, err := client.WaitAOF(ctx, 1, 0, 100) // [0 0]
func (c *Client) WaitAOF(ctx context.Context, local, replicas, timeoutMS int64) (any, error) {
	if local < 0 {
		return nil, errors.New("WAITAOF local acknowledgements must be non-negative")
	}
	if replicas < 0 {
		return nil, errors.New("WAITAOF replicas must be non-negative")
	}
	if timeoutMS < 0 {
		return nil, errors.New("WAITAOF timeout milliseconds must be non-negative")
	}
	value, err := c.typedReply(ctx, "WAITAOF", local, replicas, timeoutMS)
	return waitAOFResponse(value, err)
}

// Object returns internal facts about one key: "ENCODING", "FREQ", "IDLETIME"
// or "REFCOUNT" and then the key. [Client.KeyInfo] tells more. Legacy command,
// kept for compatibility: ferricstore2 does not support it.
//
//	encoding, err := client.Object(ctx, "ENCODING", "order:1001")
//	if err != nil {
//		return err
//	}
//	fmt.Printf("%s\n", encoding) // embstr
func (c *Client) Object(ctx context.Context, args ...any) (any, error) {
	command := append([]any{"OBJECT"}, args...)
	return c.typedReply(ctx, command...)
}

// ObjectRefCount returns 1 for a key that exists, and [ErrNil] for one that
// does not. It is there for programs ported from Redis; use
// [KeyValueStore.Exists] in new code.
//
//	_, err := client.ObjectRefCount(ctx, "order:1001")
//	missing := errors.Is(err, ferricstore.ErrNil)
//	_ = missing
func (c *Client) ObjectRefCount(ctx context.Context, key string) (int64, error) {
	value, err := c.typedReply(ctx, "OBJECT", "REFCOUNT", key)
	return nonNegativeInt64Response("OBJECT REFCOUNT", value, err)
}

// ObjectHelp returns the help text of the OBJECT command. Legacy command, kept
// for compatibility: ferricstore2 does not support it.
//
//	help, err := client.ObjectHelp(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Println(help)
func (c *Client) ObjectHelp(ctx context.Context) (any, error) {
	return c.typedReply(ctx, "OBJECT", "HELP")
}

// Publish sends a message to everyone subscribed to channel now, and returns
// how many got it. Nobody listening is not an error: it returns 0 and the
// message is gone. Use [StreamStore.Add] when a message must not be lost, and
// [Queue.Enqueue] for work.
//
//	listeners, err := client.Publish(ctx, "orders", "order:1001 paid")
//
// Receive messages with [Client.OpenPubSub]. Legacy command, kept for
// compatibility: ferricstore2 does not support it.
func (c *Client) Publish(ctx context.Context, channel, message string) (int64, error) {
	value, err := c.typedReply(ctx, "PUBLISH", channel, message)
	return nonNegativeInt64Response("PUBLISH", value, err)
}

// SPublish publishes to a shard channel, which only [PubSub.SSubscribe]
// receives. It returns the number of receivers.
//
//	listeners, err := client.SPublish(ctx, "{tenant:acme}:orders", "order:1001 paid")
func (c *Client) SPublish(ctx context.Context, channel, message string) (int64, error) {
	value, err := c.typedReply(ctx, "SPUBLISH", channel, message)
	return nonNegativeInt64Response("SPUBLISH", value, err)
}

// Subscribe sends SUBSCRIBE on the client's own connection and returns the raw
// confirmation. It does not deliver messages and does not subscribe again after
// a lost connection. Use [PubSub.Subscribe] instead:
//
//	subscription, err := client.OpenPubSub()
//	if err != nil {
//		return err
//	}
//	_, err = subscription.Subscribe(ctx, "orders")
func (c *Client) Subscribe(ctx context.Context, channels ...string) (any, error) {
	if len(channels) == 0 {
		return nil, errors.New("SUBSCRIBE requires at least one channel")
	}
	args := []any{"SUBSCRIBE"}
	for _, channel := range channels {
		args = append(args, channel)
	}
	return c.typedReply(ctx, args...)
}

// Unsubscribe ends what [Client.Subscribe] began, for the given channels or for
// all. It returns the raw confirmation.
//
//	_, err := client.Unsubscribe(ctx, "orders")
func (c *Client) Unsubscribe(ctx context.Context, channels ...string) (any, error) {
	args := []any{"UNSUBSCRIBE"}
	for _, channel := range channels {
		args = append(args, channel)
	}
	return c.typedReply(ctx, args...)
}

// PSubscribe sends PSUBSCRIBE on the client's own connection and returns the
// raw confirmation. Use [PubSub.PSubscribe] instead, which also delivers the
// messages.
//
//	subscription, err := client.OpenPubSub()
//	if err != nil {
//		return err
//	}
//	_, err = subscription.PSubscribe(ctx, "orders:*")
func (c *Client) PSubscribe(ctx context.Context, patterns ...string) (any, error) {
	if len(patterns) == 0 {
		return nil, errors.New("PSUBSCRIBE requires at least one pattern")
	}
	args := []any{"PSUBSCRIBE"}
	for _, pattern := range patterns {
		args = append(args, pattern)
	}
	return c.typedReply(ctx, args...)
}

// PUnsubscribe ends what [Client.PSubscribe] began, for the given patterns or
// for all. It returns the raw confirmation.
//
//	_, err := client.PUnsubscribe(ctx, "orders:*")
func (c *Client) PUnsubscribe(ctx context.Context, patterns ...string) (any, error) {
	args := []any{"PUNSUBSCRIBE"}
	for _, pattern := range patterns {
		args = append(args, pattern)
	}
	return c.typedReply(ctx, args...)
}

// PubSubChannels lists the channels that have a subscriber now, all of them or
// those that match a pattern. Channels reached only through patterns are not
// listed. Legacy command, kept for compatibility: ferricstore2 does not support
// it.
//
//	channels, err := client.PubSubChannels(ctx, "tenant:*")
func (c *Client) PubSubChannels(ctx context.Context, pattern string) ([]string, error) {
	args := []any{"PUBSUB", "CHANNELS"}
	if pattern != "" {
		args = append(args, pattern)
	}
	value, err := c.typedReply(ctx, args...)
	return stringArray(value, err)
}

// PubSubNumSub returns the number of subscribers of each given channel, 0 for
// one without any. Use it to skip building an expensive message that nobody
// reads. Legacy command, kept for compatibility: ferricstore2 does not support
// it.
//
//	listeners, err := client.PubSubNumSub(ctx, "prices")
//	if err != nil || listeners["prices"] == 0 {
//		return err
//	}
//	_, err = client.Publish(ctx, "prices", "EUR 1.0843")
func (c *Client) PubSubNumSub(ctx context.Context, channels ...string) (map[string]int64, error) {
	return c.pubSubCounts(ctx, "NUMSUB", channels)
}

// PubSubShardChannels lists the shard channels that have a subscriber, all of
// them or those that match a pattern.
//
//	channels, err := client.PubSubShardChannels(ctx, "")
func (c *Client) PubSubShardChannels(ctx context.Context, pattern string) ([]string, error) {
	args := []any{"PUBSUB", "SHARDCHANNELS"}
	if pattern != "" {
		args = append(args, pattern)
	}
	value, err := c.typedReply(ctx, args...)
	return stringArray(value, err)
}

// PubSubShardNumSub returns the number of subscribers of each given shard
// channel.
//
//	listeners, err := client.PubSubShardNumSub(ctx, "{tenant:acme}:orders")
func (c *Client) PubSubShardNumSub(ctx context.Context, channels ...string) (map[string]int64, error) {
	return c.pubSubCounts(ctx, "SHARDNUMSUB", channels)
}

func (c *Client) pubSubCounts(ctx context.Context, subcommand string, channels []string) (map[string]int64, error) {
	name := "PUBSUB " + subcommand
	args := []any{"PUBSUB", subcommand}
	for _, channel := range channels {
		args = append(args, channel)
	}
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	items, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("expected %s response array, got %T", name, value)
	}
	if len(items)%2 != 0 {
		return nil, fmt.Errorf("expected %s channel/count pairs, got %d items", name, len(items))
	}
	out := make(map[string]int64, len(items)/2)
	for i := 0; i < len(items); i += 2 {
		if items[i] == nil {
			return nil, fmt.Errorf("invalid %s channel at pair %d: response is nil", name, i/2)
		}
		channel, err := responseString(items[i], nil)
		if err != nil {
			return nil, fmt.Errorf("invalid %s channel at pair %d: %w", name, i/2, err)
		}
		count, err := nonNegativeInt64Response(name, items[i+1], nil)
		if err != nil {
			return nil, fmt.Errorf("invalid %s count for %q: %w", name, channel, err)
		}
		if _, exists := out[channel]; exists {
			return nil, fmt.Errorf("duplicate %s channel %q", name, channel)
		}
		out[channel] = count
	}
	return out, nil
}

// PubSubNumPat returns how many pattern subscriptions exist on the server, all
// clients together. Legacy command, kept for compatibility: ferricstore2 does
// not support it.
//
//	patterns, err := client.PubSubNumPat(ctx)
func (c *Client) PubSubNumPat(ctx context.Context) (int64, error) {
	value, err := c.typedReply(ctx, "PUBSUB", "NUMPAT")
	return nonNegativeInt64Response("PUBSUB NUMPAT", value, err)
}

// Save asks the server to store everything, for programs ported from Redis.
// ferricstore2 stores every write before it answers. Legacy command, kept for
// compatibility: ferricstore2 does not support it.
//
//	err := client.Save(ctx) // nothing to wait for
func (c *Client) Save(ctx context.Context) error {
	return c.typedStatus(ctx, "SAVE")
}

// BgSave asks for the same as [Client.Save], in the background. Legacy command,
// kept for compatibility: ferricstore2 does not support it.
//
//	err := client.BgSave(ctx) // nothing starts
func (c *Client) BgSave(ctx context.Context) error {
	return c.typedExpectedStatus(ctx, "Background saving started", "BGSAVE")
}

// LastSave returns the time of the last save, in seconds since 1970. Legacy
// command, kept for compatibility: ferricstore2 does not support it.
//
//	seconds, err := client.LastSave(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Println(time.Unix(seconds, 0))
func (c *Client) LastSave(ctx context.Context) (int64, error) {
	value, err := c.typedReply(ctx, "LASTSAVE")
	return nonNegativeInt64Response("LASTSAVE", value, err)
}

// Memory sends a MEMORY subcommand. "USAGE" with a key returns about how many
// bytes that key takes, and nil when it is missing; "STATS" returns totals as
// name, value, name, value. Legacy command, kept for compatibility:
// ferricstore2 does not support it.
//
//	size, err := client.Memory(ctx, "USAGE", "report:2026-12")
//	if err != nil {
//		return err
//	}
//	fmt.Println(size, "bytes")
func (c *Client) Memory(ctx context.Context, args ...any) (any, error) {
	command := append([]any{"MEMORY"}, args...)
	return c.typedReply(ctx, command...)
}

// Module sends a MODULE subcommand. Legacy command, kept for compatibility:
// ferricstore2 does not support it.
//
//	modules, err := client.Module(ctx, "LIST")
func (c *Client) Module(ctx context.Context, args ...any) (any, error) {
	command := append([]any{"MODULE"}, args...)
	return c.typedReply(ctx, command...)
}

// FerricStoreDoctor runs the server's own diagnosis: "CHECK" looks at the
// storage, and "CHECK", "SCOPE" with BITCASK, BLOB_REFS or FLOW_LMDB at one
// part. Longer jobs run in the background: "START", "CHECK" returns a "job_id",
// which "STATUS" and "CANCEL" take, and "LIST" shows all. Legacy command, kept
// for compatibility: ferricstore2 does not support it.
//
//	report, err := client.FerricStoreDoctor(ctx, "CHECK")
//	if err != nil {
//		return err
//	}
//	fmt.Printf("%s\n", report.(map[string]any)["status"]) // ok
func (c *Client) FerricStoreDoctor(ctx context.Context, args ...any) (any, error) {
	command := append([]any{"FERRICSTORE.DOCTOR"}, args...)
	return c.typedReply(ctx, command...)
}
