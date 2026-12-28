package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Executor sends one command and returns its reply. It is the seam between
// [Client] and the wire: [NativeExecutor], [HTTPExecutor],
// [TopologyNativeExecutor], [AutoBatchExecutor] and [BufferedExecutor] all
// implement it, and a test can supply its own to run without a server:
//
//	type recorder struct{ commands [][]any }
//
//	func (r *recorder) Do(ctx context.Context, args ...any) (any, error) {
//		r.commands = append(r.commands, args)
//		return "OK", nil
//	}
//
// Pass an implementation to [NewClientWithExecutor].
type Executor interface {
	// Do sends one command, its name first and then its arguments, and waits
	// for the reply. It must respect the deadline and the cancellation of ctx.
	Do(ctx context.Context, args ...any) (any, error)
}

var errClientExecutorRequired = errors.New("ferricstore client requires an executor")

type missingClientExecutor struct{}

func (missingClientExecutor) Do(context.Context, ...any) (any, error) {
	return nil, markCommandNotSent(errClientExecutorRequired)
}

type pipelineExecutor interface {
	Pipeline(ctx context.Context, commands [][]any) ([]any, error)
}

type pipelineItemResult struct {
	value any
	err   error
}

type commandStateExecutor interface {
	doWithState(ctx context.Context, args ...any) (any, bool, error)
}

type typedCommandStateExecutor interface {
	doTypedWithState(ctx context.Context, allowQueued bool, args ...any) (any, bool, error)
}

// PipelineFailure is one command of a pipeline that failed. The commands before
// and after it were run all the same. See [PipelineError].
type PipelineFailure struct {
	// Index is the position of the failed command in the slice given to
	// Pipeline, counted from 0.
	Index int
	// Err is the reason this command failed; the other commands are not
	// affected by it.
	Err error
}

// PipelineError reports every command of a pipeline that failed, while Pipeline
// still returns the complete result slice. The commands that are not listed did
// run, so repeat only the listed ones. Failed positions in the result slice
// hold the same error.
//
//	results, err := client.Pipeline(ctx, [][]any{
//		{"SET", "order:1", "paid"},
//		{"INCR", "order:1"}, // fails: the value is not a number
//	})
//	var failed *ferricstore.PipelineError
//	if errors.As(err, &failed) {
//		for _, failure := range failed.Failures {
//			slog.Warn("command failed", "position", failure.Index, "error", failure.Err)
//		}
//	}
//	_ = results[0] // still the reply of SET
type PipelineError struct {
	// Failures lists the failed commands in the order they were sent; it holds
	// at least one.
	Failures []PipelineFailure
}

// Error names the first failed command, and says how many others failed too.
func (e *PipelineError) Error() string {
	if e == nil || len(e.Failures) == 0 {
		return ""
	}
	failure := e.Failures[0]
	if len(e.Failures) == 1 {
		return fmt.Sprintf("ferricstore pipeline command %d failed: %v", failure.Index, failure.Err)
	}
	return fmt.Sprintf("ferricstore pipeline completed with %d command failures (first at command %d: %v)", len(e.Failures), failure.Index, failure.Err)
}

// Unwrap returns the reason of each failure, so that [errors.Is] and
// [errors.As] look through all of them.
func (e *PipelineError) Unwrap() []error {
	if e == nil {
		return nil
	}
	errs := make([]error, 0, len(e.Failures))
	for _, failure := range e.Failures {
		if failure.Err != nil {
			errs = append(errs, failure.Err)
		}
	}
	return errs
}

type detailedPipelineExecutor interface {
	pipelineDetailed(ctx context.Context, commands [][]any) ([]pipelineItemResult, error)
}

// ClientOption changes how a [Client] is built, for example its codec with
// [WithCodec] or its connection with [WithNativeOptions] and [WithHTTPOptions].
// Options apply in the order given, and a nil option is skipped.
type ClientOption func(*Client)

// WithCodec sets how values such as payloads, named values and key-value data
// are turned into bytes and back. The default, [RawCodec], accepts only strings
// and bytes, so a client that stores maps or structs needs another one:
//
//	client := ferricstore.NewClient("127.0.0.1:6388",
//		ferricstore.WithCodec(ferricstore.JSONCodec{}))
//
// Every process that reads the same data must use the same codec. The client
// calls your own codec from one goroutine at a time and copies what it returns;
// use [WithConcurrentCodec] to remove that cost. A nil codec is ignored.
func WithCodec(codec Codec) ClientOption {
	return func(c *Client) {
		if !codecIsNil(codec) {
			c.codec = codecForClient(codec)
		}
	}
}

// WithConcurrentCodec sets a codec that the client may call from several
// goroutines at once, without a lock and without copying the result. Use it for
// a codec that costs much CPU time, such as compression, once a profile shows
// that calls wait for each other in [WithCodec].
//
// The codec must be safe for overlapping calls, and every mutable value it
// returns must belong to the caller. A codec that reuses a buffer corrupts data
// here.
//
//	type gzipJSON struct{ ferricstore.JSONCodec } // Encode and Decode keep no state
//
//	client := ferricstore.NewClient("127.0.0.1:6388",
//		ferricstore.WithConcurrentCodec(gzipJSON{}))
func WithConcurrentCodec(codec Codec) ClientOption {
	return func(c *Client) {
		if !codecIsNil(codec) {
			c.codec = concurrentCodecForClient(codec)
		}
	}
}

// WithNativeOptions sets connection options such as credentials, TLS and
// timeouts for the native connection that [NewClient] or [NewClientFromURL]
// opens. It does nothing for a client on an http:// URL, and nothing for
// [NewClientWithExecutor]: configure that executor when you build it.
//
//	client := ferricstore.NewClient("flows.internal:6389",
//		ferricstore.WithNativeOptions(
//			ferricstore.WithNativeTLS(nil), // the certificate authorities of the system
//			ferricstore.WithNativeCredentials("billing", os.Getenv("FERRICSTORE_PASSWORD")),
//			ferricstore.WithNativeTimeout(5*time.Second),
//		))
func WithNativeOptions(opts ...NativeOption) ClientOption {
	return func(c *Client) {
		if !c.ownsTransportConfiguration {
			return
		}
		native, ok := c.exec.(*NativeExecutor)
		if !ok || native == nil {
			return
		}
		applyNativeOptions(&native.opts, opts...)
		if native.flow != nil {
			native.flow.mu.Lock()
			native.flow.maxQueued = max(0, native.opts.MaxQueuedRequests)
			native.flow.mu.Unlock()
		}
	}
}

// Client talks to one ferricstore2 server, or to a cluster of them. Its own
// methods are the Flow commands, such as [Client.Create], [Client.ClaimJobs]
// and [Client.Complete]; methods such as [Client.KV] and [Client.Hash] return
// helpers for key-value commands, which are kept for compatibility and which
// ferricstore2 does not support.
//
// Create one client when the process starts, share it between all goroutines,
// and close it at the end. It holds one connection, on which many calls run at
// the same time.
//
//	client := ferricstore.NewClient("127.0.0.1:6388",
//		ferricstore.WithCodec(ferricstore.JSONCodec{}))
//	defer client.Close()
//
// To run handlers for work, build a [QueueClient] or a [Workflow] on top of the
// client.
type Client struct {
	exec                       Executor
	closer                     func() error
	codec                      Codec
	ownsTransportConfiguration bool

	sessionGate  sessionGate
	legacyGate   sessionGate
	legacyMu     sync.Mutex
	legacy       commandSession
	legacyMulti  bool
	legacyActive atomic.Bool

	kv          *KeyValueStore
	hash        *HashStore
	list        *ListStore
	set         *SetStore
	zset        *SortedSetStore
	stream      *StreamStore
	bitmap      *BitmapStore
	hyperloglog *HyperLogLogStore
	geo         *GeoStore
	bloom       *BloomFilterStore
	cuckoo      *CuckooFilterStore
	cms         *CountMinSketchStore
	topk        *TopKStore
	tdigest     *TDigestStore
}

// NewClient returns a client for the server at addr, a "host:port" whose port
// is 6388 when left out. Use it when the address is fixed or comes from your
// own configuration; [NewClientFromURL] also takes the user, the password and
// TLS from one string.
//
// It does not connect. The first command does, so a wrong address or password
// shows up as the error of that command. Without options the client uses
// [RawCodec], a 30-second timeout for each command, and no TLS.
//
//	client := ferricstore.NewClient("127.0.0.1:6388")
//	defer client.Close()
//
//	if _, err := client.Ping(ctx); err != nil {
//		return fmt.Errorf("FerricStore is not reachable: %w", err)
//	}
func NewClient(addr string, opts ...ClientOption) *Client {
	exec := NewNativeExecutor(addr)
	client := newClientWithExecutor(exec, true, opts...)
	client.closer = exec.Close
	return client
}

// NewClientFromURL returns a client for the server in a URL, which suits a
// setting such as FERRICSTORE_URL. The scheme selects the transport:
//
//   - ferric://host:6388 is the native protocol, and ferrics://host:6389 is the
//     same over TLS.
//   - http://host:port and https://host:port send each command as a separate
//     request, for networks that let only HTTP through.
//
// A user and password may stand before the host, and "?timeout=5s" sets the
// time allowed for each command. A path, a fragment or any other query option
// is an error, and so is an unknown scheme; the function does not connect.
//
//	client, err := ferricstore.NewClientFromURL(
//		"ferrics://"+url.UserPassword("billing", password).String()+"@flows.internal:6389?timeout=5s",
//		ferricstore.WithCodec(ferricstore.JSONCodec{}))
//	if err != nil {
//		return err
//	}
//	defer client.Close()
func NewClientFromURL(rawurl string, opts ...ClientOption) (*Client, error) {
	scheme, _, _ := strings.Cut(rawurl, ":")
	switch strings.ToLower(scheme) {
	case "http", "https":
		exec, err := NewHTTPExecutorFromURL(rawurl)
		if err != nil {
			return nil, err
		}
		client := newClientWithExecutor(exec, true, opts...)
		if exec.configErr != nil {
			_ = exec.Close()
			return nil, exec.configErr
		}
		client.closer = exec.Close
		return client, nil
	case "ferric", "ferrics":
		exec, err := NewNativeExecutorFromURL(rawurl)
		if err != nil {
			return nil, err
		}
		client := newClientWithExecutor(exec, true, opts...)
		client.closer = exec.Close
		return client, nil
	default:
		return nil, errors.New("FerricStore URLs must use ferric://, ferrics://, http://, or https://")
	}
}

// NewClientWithExecutor returns a client that sends its commands through exec.
// Use it for an executor you configured yourself, for a wrapper that measures
// or logs commands, or for a fake in a test:
//
//	executor := ferricstore.NewNativeExecutor("127.0.0.1:6388",
//		ferricstore.WithNativeLanes(16))
//	client := ferricstore.NewClientWithExecutor(executor,
//		ferricstore.WithCodec(ferricstore.JSONCodec{}))
//	defer client.Close()
//
// [Client.Close] also closes exec when exec has a Close method.
// [WithNativeOptions] and [WithHTTPOptions] have no effect here.
func NewClientWithExecutor(exec Executor, opts ...ClientOption) *Client {
	return newClientWithExecutor(exec, false, opts...)
}

func newClientWithExecutor(exec Executor, ownsTransportConfiguration bool, opts ...ClientOption) *Client {
	if interfaceIsNil(exec) {
		exec = missingClientExecutor{}
	}
	client := &Client{
		exec:                       exec,
		codec:                      RawCodec{},
		ownsTransportConfiguration: ownsTransportConfiguration,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(client)
		}
	}
	client.kv = &KeyValueStore{client: client}
	client.hash = &HashStore{client: client}
	client.list = &ListStore{client: client}
	client.set = &SetStore{client: client}
	client.zset = &SortedSetStore{client: client}
	client.stream = &StreamStore{client: client}
	client.bitmap = &BitmapStore{client: client}
	client.hyperloglog = &HyperLogLogStore{client: client}
	client.geo = &GeoStore{client: client}
	client.bloom = &BloomFilterStore{client: client}
	client.cuckoo = &CuckooFilterStore{client: client}
	client.cms = &CountMinSketchStore{client: client}
	client.topk = &TopKStore{client: client}
	client.tdigest = &TDigestStore{client: client}
	return client
}

// Close ends an open transaction and closes the connection. Calls still waiting
// for a reply fail. Stop workers first, or their last results are lost. It is
// safe to call Close more than once.
func (c *Client) Close() error {
	c.legacyMu.Lock()
	legacy := c.legacy
	c.setLegacySessionLocked(nil)
	c.legacyMu.Unlock()
	if legacy != nil {
		legacy.Abort(net.ErrClosed)
	}
	if c.closer == nil {
		return nil
	}
	return c.closer()
}

// DroppedEvents counts the server events this client threw away because nobody
// read them fast enough; a number that grows means [PubSub.Next] or
// [PubSub.NextEvent] is called too rarely. It is 0 for a transport without
// events, such as HTTP.
func (c *Client) DroppedEvents() uint64 {
	if c == nil {
		return 0
	}
	switch exec := eventExecutor(c.exec).(type) {
	case *NativeExecutor:
		return exec.DroppedEvents()
	case *TopologyNativeExecutor:
		return exec.DroppedEvents()
	default:
		return 0
	}
}

// Codec returns the codec of this client, which other code can use to encode a
// value the same way.
func (c *Client) Codec() Codec { return originalCodec(c.codec) }

// KV returns the commands for plain keys: get, set, counters, expiry, locks and
// rate limits.
func (c *Client) KV() *KeyValueStore { return c.kv }

// Hash returns the commands for hashes: one key that holds named fields, such
// as a user profile.
func (c *Client) Hash() *HashStore { return c.hash }

// ListStore returns the commands for lists: ordered values that you add and
// take at both ends.
func (c *Client) ListStore() *ListStore { return c.list }

// SetStore returns the commands for sets: unordered values without duplicates,
// such as tags.
func (c *Client) SetStore() *SetStore { return c.set }

// SortedSet returns the commands for sorted sets: members ordered by a score,
// such as a leaderboard.
func (c *Client) SortedSet() *SortedSetStore { return c.zset }

// Stream returns the commands for streams: append-only logs that several
// consumers can share.
func (c *Client) Stream() *StreamStore { return c.stream }

// Bitmap returns the commands for single bits of a value, such as one bit for
// each user who was active today.
func (c *Client) Bitmap() *BitmapStore { return c.bitmap }

// HyperLogLog returns the commands that estimate how many different values were
// seen, in a small fixed space.
func (c *Client) HyperLogLog() *HyperLogLogStore { return c.hyperloglog }

// Geo returns the commands for positions on the map: store places, and find
// those near a point.
func (c *Client) Geo() *GeoStore { return c.geo }

// Bloom returns the commands for Bloom filters: a small answer to "was this
// seen before?" that is sometimes a wrong yes and never a wrong no.
func (c *Client) Bloom() *BloomFilterStore { return c.bloom }

// Cuckoo returns the commands for Cuckoo filters, which work like Bloom filters
// and can also forget an item.
func (c *Client) Cuckoo() *CuckooFilterStore { return c.cuckoo }

// CountMinSketch returns the commands that estimate how often each value was
// seen, in a small fixed space.
func (c *Client) CountMinSketch() *CountMinSketchStore { return c.cms }

// TopK returns the commands that keep the most frequent values of a stream.
func (c *Client) TopK() *TopKStore { return c.topk }

// TDigest returns the commands that estimate percentiles, such as the 99th
// percentile of a response time.
func (c *Client) TDigest() *TDigestStore { return c.tdigest }

// Command sends any command by name and returns the reply as the server gave
// it, without the codec. Use it for a command that has no method in this
// package, and prefer the method when there is one.
//
// Replies arrive as int64, float64, []byte, []any, map[string]any or nil. For a
// command unknown to this package on a cluster, use [Client.CommandForKey],
// which says where to send it. WATCH, MULTI, EXEC and DISCARD are refused here
// because they belong to one connection: use [Client.Transaction].
//
//	reply, err := client.Command(ctx, "OBJECT", "ENCODING", "order:1001")
//	if err != nil {
//		return err
//	}
//	fmt.Printf("%s\n", reply)
func (c *Client) Command(ctx context.Context, args ...any) (any, error) {
	if err := validateCommandArgs(args); err != nil {
		return nil, err
	}
	if name, stateful := connectionStateCommand(args); stateful {
		return nil, fmt.Errorf("%s requires Watch, Multi, Transaction, Exec, Discard, or Unwatch so the SDK can pin a connection", name)
	}
	if err := c.legacyGate.readLock(ctx); err != nil {
		return nil, err
	}
	defer c.legacyGate.readUnlock()
	if session, multi := c.currentLegacySessionState(); session != nil {
		payload := affineCommandArgs(args)
		if multi {
			if err := validateV080TransactionCommand(payload); err != nil {
				return nil, err
			}
		}
		return session.Do(ctx, payload...)
	}
	return c.commandWithoutLegacy(ctx, args...)
}

func (c *Client) commandWithoutLegacy(ctx context.Context, args ...any) (any, error) {
	value, _, err := c.commandWithoutLegacyWithState(ctx, args...)
	return value, err
}

func (c *Client) commandWithoutLegacyWithState(ctx context.Context, args ...any) (any, bool, error) {
	return c.commandWithoutLegacyWithQueuePolicy(ctx, true, args...)
}

func (c *Client) commandWithoutLegacyWithQueuePolicy(
	ctx context.Context,
	allowQueued bool,
	args ...any,
) (any, bool, error) {
	if _, ownsSessions := c.exec.(commandSessionProvider); ownsSessions {
		return c.commandUnlockedWithQueuePolicy(ctx, allowQueued, args...)
	}
	if err := c.sessionGate.readLock(ctx); err != nil {
		return nil, false, err
	}
	defer c.sessionGate.readUnlock()
	return c.commandUnlockedWithQueuePolicy(ctx, allowQueued, args...)
}

func (c *Client) commandUnlocked(ctx context.Context, args ...any) (any, error) {
	value, _, err := c.commandUnlockedWithState(ctx, args...)
	return value, err
}

func (c *Client) commandUnlockedWithState(ctx context.Context, args ...any) (any, bool, error) {
	args = commandArgsForExecutor(c.exec, args)
	return c.commandUnlockedWithPreparedState(ctx, args...)
}

func (c *Client) commandUnlockedWithPreparedState(ctx context.Context, args ...any) (any, bool, error) {
	if err := validateCommandArgs(args); err != nil {
		return nil, false, err
	}
	if exec, ok := c.exec.(commandStateExecutor); ok {
		return exec.doWithState(ctx, args...)
	}
	value, err := c.exec.Do(ctx, args...)
	return value, false, err
}

func (c *Client) commandUnlockedWithQueuePolicy(
	ctx context.Context,
	allowQueued bool,
	args ...any,
) (any, bool, error) {
	args = commandArgsForExecutor(c.exec, args)
	if exec, ok := c.exec.(typedCommandStateExecutor); ok {
		return exec.doTypedWithState(ctx, allowQueued, args...)
	}
	return c.commandUnlockedWithPreparedState(ctx, args...)
}

func nowMS() int64 {
	return time.Now().UnixMilli()
}

func (c *Client) encode(value any) (any, error) {
	if executorSupportsDeferredCodec(c.exec, c.codec) {
		return nativeDeferredCodecValue{codec: c.codec, value: value}, nil
	}
	encoded, err := c.codec.Encode(value)
	if err != nil {
		return nil, markLocalEncodeError(err)
	}
	return encoded, nil
}

func (c *Client) encodeWithByteLimit(command, field string, value any, limit int) (any, error) {
	encoded, err := c.encode(value)
	if err != nil {
		return nil, err
	}
	if deferred, ok := encoded.(nativeDeferredCodecValue); ok {
		deferred.command = command
		deferred.encodedValueLabel = field
		deferred.maxEncodedBytes = limit
		return deferred, nil
	}
	if err := validateEncodedByteLimit(command, field, encoded, limit); err != nil {
		return nil, markLocalEncodeError(err)
	}
	return encoded, nil
}

func appendOpt(args *[]any, name string, value any) {
	switch v := value.(type) {
	case string:
		if v != "" {
			*args = append(*args, name, v)
		}
	case []byte:
		if v != nil {
			*args = append(*args, name, v)
		}
	case int64:
		*args = append(*args, name, v)
	case int:
		*args = append(*args, name, v)
	default:
		if value != nil {
			*args = append(*args, name, value)
		}
	}
}

func appendBoolPtr(args *[]any, name string, value *bool) {
	if value == nil {
		return
	}
	if *value {
		*args = append(*args, name, "true")
	} else {
		*args = append(*args, name, "false")
	}
}

func appendPayloadRead(args *[]any, payload *bool, maxBytes *int64) {
	if payload != nil && !*payload {
		*args = append(*args, "NOPAYLOAD")
		return
	}
	if (payload != nil && *payload) || maxBytes != nil {
		*args = append(*args, "PAYLOAD")
	}
	if maxBytes != nil {
		*args = append(*args, "MAXBYTES", *maxBytes)
	}
}

func appendInt64Ptr(args *[]any, name string, value *int64) {
	if value != nil {
		*args = append(*args, name, *value)
	}
}

func appendIntPtr(args *[]any, name string, value *int) {
	if value != nil {
		*args = append(*args, name, *value)
	}
}

func appendScanCount(args *[]any, count *int) {
	if count != nil && *count != 10 {
		*args = append(*args, "COUNT", *count)
	}
}

func (c *Client) appendEncoded(args *[]any, name string, value any) error {
	if value == nil {
		return nil
	}
	encoded, err := c.encode(value)
	if err != nil {
		return err
	}
	appendOpt(args, name, encoded)
	return nil
}

func (c *Client) appendNamedValues(args *[]any, named NamedValues) error {
	if keys := deterministicMapKeysForCodec(named.Values, c.codec); keys != nil {
		for _, name := range keys {
			if err := c.appendNamedValue(args, name, named.Values[name]); err != nil {
				return err
			}
		}
	} else {
		for name, value := range named.Values {
			if err := c.appendNamedValue(args, name, value); err != nil {
				return err
			}
		}
	}
	for name, ref := range named.ValueRefs {
		*args = append(*args, "VALUE_REF", name, ref)
	}
	for _, name := range named.DropValues {
		*args = append(*args, "DROP_VALUE", name)
	}
	for _, name := range named.OverrideValues {
		*args = append(*args, "OVERRIDE_VALUE", name)
	}
	return nil
}

func (c *Client) appendNamedValue(args *[]any, name string, value any) error {
	encoded, err := c.encode(value)
	if err != nil {
		return err
	}
	*args = append(*args, "VALUE", name, encoded)
	return nil
}

func appendValueReturn(args *[]any, values []string) {
	for _, name := range values {
		*args = append(*args, "VALUE", name)
	}
}
