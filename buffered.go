package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

var errBufferedClientRequired = errors.New("ferricstore buffered executor requires a client")

const (
	defaultBufferedMaxCommands = 4096
	defaultBufferedMaxBytes    = 16 * 1024 * 1024
)

// ErrBufferedCapacity means a [BufferedExecutor] is full: call Flush, or raise
// its limits. The command was not queued.
var ErrBufferedCapacity = errors.New("ferricstore buffered executor capacity exceeded")

// BufferedOptions limits what a [BufferedExecutor] holds between two flushes.
//
//	importer := ferricstore.NewBufferedExecutorWithOptions(client, ferricstore.BufferedOptions{
//		MaxCommands: 500,
//		MaxBytes:    4 << 20, // 4 MiB
//	})
//	defer importer.Flush(ctx)
type BufferedOptions struct {
	// MaxCommands is how many commands may wait for Flush. The default is
	// 4,096, also for a value below 1.
	MaxCommands int
	// MaxBytes is how many bytes of keys and values may wait for Flush. The
	// default is 16 MiB, also for a value below 1.
	MaxBytes int
}

// BufferedExecutor collects commands in memory and sends them together when you
// call Flush, for an import that knows itself when a batch is complete. For a
// server with many concurrent callers use [AutoBatchExecutor], which sends by
// itself.
//
// Nothing is stored before Flush, and a crash loses the queue. Do answers
// "QUEUED", so methods that need a real reply fail with
// [ErrTypedReplyBuffered]; methods that return only an error, such as
// [KeyValueStore.Set], work:
//
//	buffer := ferricstore.NewBufferedExecutor(client)
//	importer := ferricstore.NewClientWithExecutor(buffer)
//	for id, status := range map[string]string{"1001": "paid", "1002": "open"} {
//		if err := importer.KV().Set(ctx, "order:"+id, status); err != nil {
//			return err
//		}
//	}
//	_, err := buffer.Flush(ctx)
type BufferedExecutor struct {
	mu          sync.Mutex
	flushMu     contextMutex
	client      *Client
	commands    [][]any
	queuedBytes int
	maxCommands int
	maxBytes    int
	tooLargeErr error
	flushes     atomic.Int64
	sent        atomic.Int64
	maxDepth    atomic.Int64

	// Flushes counts the flushes so far.
	//
	// Deprecated: use [BufferedExecutor.Stats], which is safe while other
	// goroutines work.
	Flushes int64
	// CommandsSent counts the commands sent so far.
	//
	// Deprecated: use [BufferedExecutor.Stats], which is safe while other
	// goroutines work.
	CommandsSent int64
	// MaxDepth is the longest the queue has been.
	//
	// Deprecated: use [BufferedExecutor.Stats], which is safe while other
	// goroutines work.
	MaxDepth int64
}

// BufferedStats is a snapshot of how a [BufferedExecutor] is used, to choose
// its limits.
type BufferedStats struct {
	// Flushes counts the flushes that sent at least one command.
	Flushes int64
	// CommandsSent counts the commands sent in all flushes together.
	CommandsSent int64
	// MaxDepth is the largest number of commands that waited at the same time.
	MaxDepth int64
}

// BufferedFlushError says that a flush failed and hands back its commands,
// which are no longer in the queue. After a broken connection some of them may
// have run, so repeat only commands that may run twice, such as SET.
//
//	buffer := ferricstore.NewBufferedExecutor(client)
//	_, _ = buffer.Do(ctx, "SET", "order:1001", "paid")
//
//	_, err := buffer.Flush(ctx)
//	var failed *ferricstore.BufferedFlushError
//	if errors.As(err, &failed) {
//		for _, command := range failed.Commands {
//			slog.Warn("not confirmed", "command", command[0], "key", command[1])
//		}
//	}
type BufferedFlushError struct {
	// Err is why the flush failed. For commands that failed one by one it is a
	// [PipelineError].
	Err error
	// Commands holds every command of this flush, in order, each with its name
	// first.
	Commands [][]any
}

// Error returns the text of Err.
func (e *BufferedFlushError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("ferricstore buffered flush failed for %d commands: %v", len(e.Commands), e.Err)
}

// Unwrap returns Err, for [errors.Is] and [errors.As].
func (e *BufferedFlushError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// NewBufferedExecutor returns a queue in front of client with room for 4,096
// commands and 16 MiB. Give it to [NewClientWithExecutor] to queue through the
// usual methods, or call Do yourself:
//
//	buffer := ferricstore.NewBufferedExecutor(client)
//	for _, id := range []string{"1001", "1002"} {
//		if _, err := buffer.Do(ctx, "INCR", "views:"+id); err != nil {
//			return err
//		}
//	}
//	replies, err := buffer.Flush(ctx) // []any{int64(1), int64(1)}
func NewBufferedExecutor(client *Client) *BufferedExecutor {
	return NewBufferedExecutorWithOptions(client, BufferedOptions{})
}

// NewBufferedExecutorWithOptions is [NewBufferedExecutor] with your own limits.
// Use it to send smaller batches, or to hold more than 4,096 commands.
//
//	buffer := ferricstore.NewBufferedExecutorWithOptions(client, ferricstore.BufferedOptions{MaxCommands: 200})
//	_, err := buffer.Do(ctx, "SET", "order:1001", "paid")
//	if errors.Is(err, ferricstore.ErrBufferedCapacity) {
//		_, err = buffer.Flush(ctx)
//	}
func NewBufferedExecutorWithOptions(client *Client, opt BufferedOptions) *BufferedExecutor {
	if opt.MaxCommands <= 0 {
		opt.MaxCommands = defaultBufferedMaxCommands
	}
	if opt.MaxBytes <= 0 {
		opt.MaxBytes = defaultBufferedMaxBytes
	}
	return &BufferedExecutor{
		client:      client,
		maxCommands: opt.MaxCommands,
		maxBytes:    opt.MaxBytes,
		tooLargeErr: fmt.Errorf("%w: command exceeds %d retained bytes", ErrBufferedCapacity, opt.MaxBytes),
	}
}

// Do adds one command to the queue and returns "QUEUED". A full queue is
// [ErrBufferedCapacity], and then the command is not in it.
//
//	buffer := ferricstore.NewBufferedExecutor(client)
//	if _, err := buffer.Do(ctx, "LPUSH", "mail:out", "receipt-1001"); err != nil {
//		return err
//	}
//	_, err := buffer.Flush(ctx)
func (e *BufferedExecutor) Do(ctx context.Context, args ...any) (any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateCommandArgs(args); err != nil {
		return nil, err
	}
	e.mu.Lock()
	if len(e.commands) >= e.maxCommands {
		e.mu.Unlock()
		return nil, fmt.Errorf("%w: maximum command count is %d", ErrBufferedCapacity, e.maxCommands)
	}
	e.mu.Unlock()
	commandBytes, fits := bufferedCommandRetainedSize(args, e.maxBytes)
	if !fits {
		return nil, e.tooLargeErr
	}
	copied, err := snapshotCommandArgs(args)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(e.commands) >= e.maxCommands {
		return nil, fmt.Errorf("%w: maximum command count is %d", ErrBufferedCapacity, e.maxCommands)
	}
	if commandBytes > e.maxBytes-e.queuedBytes {
		return nil, fmt.Errorf("%w: maximum retained bytes is %d", ErrBufferedCapacity, e.maxBytes)
	}
	e.commands = append(e.commands, copied)
	e.queuedBytes += commandBytes
	return []byte("QUEUED"), nil
}

func (e *BufferedExecutor) doTypedWithState(
	ctx context.Context,
	allowQueued bool,
	args ...any,
) (any, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if !allowQueued {
		return nil, false, ErrTypedReplyBuffered
	}
	value, err := e.Do(ctx, args...)
	return value, err == nil, err
}

// Flush sends everything in the queue as one pipeline and returns the replies
// in the order of the commands. An empty queue gives nil and no error. The
// queue is empty afterwards also when the flush fails: a [BufferedFlushError]
// then holds the commands.
//
//	buffer := ferricstore.NewBufferedExecutor(client)
//	_, _ = buffer.Do(ctx, "SET", "order:1001", "paid")
//	_, _ = buffer.Do(ctx, "GET", "order:1001")
//	replies, err := buffer.Flush(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Printf("%s\n", replies[1]) // paid
func (e *BufferedExecutor) Flush(ctx context.Context) ([]any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := e.flushMu.LockContext(ctx); err != nil {
		return nil, err
	}
	defer e.flushMu.Unlock()
	e.mu.Lock()
	if err := ctx.Err(); err != nil {
		e.mu.Unlock()
		return nil, err
	}
	if len(e.commands) == 0 {
		e.mu.Unlock()
		return nil, nil
	}
	client := e.client
	if client == nil {
		e.mu.Unlock()
		return nil, errBufferedClientRequired
	}
	commands := e.commands
	e.commands = nil
	e.queuedBytes = 0
	depth := int64(len(commands))
	e.flushes.Add(1)
	e.sent.Add(depth)
	for previous := e.maxDepth.Load(); depth > previous && !e.maxDepth.CompareAndSwap(previous, depth); previous = e.maxDepth.Load() {
	}
	e.Flushes++
	e.CommandsSent += depth
	if depth > e.MaxDepth {
		e.MaxDepth = depth
	}
	e.mu.Unlock()
	values, err := client.Pipeline(ctx, commands)
	if err != nil {
		return values, &BufferedFlushError{Err: err, Commands: commands}
	}
	return values, nil
}

// Stats returns the counters of this queue; it is safe while other goroutines
// use it.
func (e *BufferedExecutor) Stats() BufferedStats {
	if e == nil {
		return BufferedStats{}
	}
	return BufferedStats{
		Flushes:      e.flushes.Load(),
		CommandsSent: e.sent.Load(),
		MaxDepth:     e.maxDepth.Load(),
	}
}
