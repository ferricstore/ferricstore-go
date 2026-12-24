package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultAutoBatchMaxSize       = 100
	defaultAutoBatchFlushInterval = time.Millisecond
	defaultAutoBatchQueueSize     = 4096
	defaultAutoBatchFlushTimeout  = 30 * time.Second
	defaultAutoBatchCloseTimeout  = 30 * time.Second
)

var errAutoBatchClosed = errors.New("ferricstore autobatch executor is closed")

// AutoBatchOptions sets how an [AutoBatchExecutor] groups commands. The zero
// value is a good start; change it after measuring.
//
//	client := ferricstore.NewAutoBatchClient("127.0.0.1:6388", ferricstore.AutoBatchOptions{
//		MaxSize:       500,                  // larger batches for an import
//		FlushInterval: 5 * time.Millisecond, // and time to fill them
//	})
//	defer client.Close()
type AutoBatchOptions struct {
	// MaxSize sends a batch as soon as it holds this many commands. The default
	// is 100.
	MaxSize int
	// FlushInterval sends a smaller batch when its first command has waited
	// this long. It is the delay a lone command pays. The default is 1
	// millisecond.
	FlushInterval time.Duration
	// QueueSize is how many commands may wait to join a batch. The default is
	// 4,096; when it is full, callers wait.
	QueueSize int
	// FlushTimeout limits how long sending one batch may take. The default is
	// 30 seconds.
	FlushTimeout time.Duration
	// ShutdownTimeout limits how long Close may take to send what still waits.
	// The default is 30 seconds.
	ShutdownTimeout time.Duration
}

// AutoBatchExecutor joins commands from many goroutines into batches behind
// their backs. Each caller waits for its own reply as usual, so nothing in the
// calling code changes. It raises the throughput of many small concurrent
// commands and adds up to FlushInterval to a lone one. Blocking commands, such
// as a claim that waits, go around the batch.
//
// [NewAutoBatchClient] puts one behind a [Client]; a server that creates Flows
// in web requests can use that.
type AutoBatchExecutor struct {
	client          *Client
	requests        chan autoBatchRequest
	queueSlots      chan struct{}
	pipelineSlot    chan struct{}
	closed          chan struct{}
	done            chan struct{}
	submitMu        sync.RWMutex
	closeOnce       sync.Once
	isClosed        atomic.Bool
	closeErrMu      sync.Mutex
	closeErr        error
	codecMu         sync.Mutex
	shutdownTimeout time.Duration
}

type autoBatchRequest struct {
	ctx     context.Context
	args    []any
	result  chan autoBatchResult
	control *autoBatchRequestControl
}

type autoBatchResult struct {
	value any
	err   error
}

// NewAutoBatchExecutor returns a batching layer in front of client and starts
// its goroutine. Close it before you close client. Use [NewAutoBatchClient]
// when you do not need the plain client as well.
//
//	batches := ferricstore.NewAutoBatchExecutor(client, ferricstore.AutoBatchOptions{})
//	defer batches.Close()
//	events := ferricstore.NewClientWithExecutor(batches)
//
//	_, err := events.KV().Incr(ctx, "views:home")
func NewAutoBatchExecutor(client *Client, opt AutoBatchOptions) *AutoBatchExecutor {
	if opt.MaxSize <= 0 {
		opt.MaxSize = defaultAutoBatchMaxSize
	}
	if opt.FlushInterval <= 0 {
		opt.FlushInterval = defaultAutoBatchFlushInterval
	}
	if opt.QueueSize <= 0 {
		opt.QueueSize = defaultAutoBatchQueueSize
	}
	if opt.FlushTimeout <= 0 {
		opt.FlushTimeout = defaultAutoBatchFlushTimeout
	}
	if opt.ShutdownTimeout <= 0 {
		opt.ShutdownTimeout = defaultAutoBatchCloseTimeout
	}
	exec := &AutoBatchExecutor{
		client:          client,
		requests:        make(chan autoBatchRequest, opt.QueueSize),
		queueSlots:      make(chan struct{}, opt.QueueSize),
		pipelineSlot:    make(chan struct{}, 1),
		closed:          make(chan struct{}),
		done:            make(chan struct{}),
		shutdownTimeout: opt.ShutdownTimeout,
	}
	for range opt.QueueSize {
		exec.queueSlots <- struct{}{}
	}
	exec.pipelineSlot <- struct{}{}
	go exec.loop(opt)
	return exec
}

// NewAutoBatchClient returns a client whose concurrent commands travel in
// batches, for a process where many goroutines send small commands at the same
// time. Its Close sends what still waits and then closes the connection.
//
//	client := ferricstore.NewAutoBatchClient("127.0.0.1:6388", ferricstore.AutoBatchOptions{},
//		ferricstore.WithCodec(ferricstore.JSONCodec{}))
//	defer client.Close()
//
//	var group sync.WaitGroup
//	for page := range 1_000 {
//		group.Add(1)
//		go func() {
//			defer group.Done()
//			_, _ = client.KV().Incr(ctx, fmt.Sprintf("views:%d", page))
//		}()
//	}
//	group.Wait() // about 10 round trips, not 1,000
func NewAutoBatchClient(addr string, batch AutoBatchOptions, opts ...ClientOption) *Client {
	base := NewClient(addr, opts...)
	return newAutoBatchClient(base, batch)
}

// NewAutoBatchClientFromURL is [NewAutoBatchClient] for a URL, with the rules
// of [NewClientFromURL].
//
//	client, err := ferricstore.NewAutoBatchClientFromURL(os.Getenv("FERRICSTORE_URL"),
//		ferricstore.AutoBatchOptions{MaxSize: 200})
//	if err != nil {
//		return err
//	}
//	defer client.Close()
func NewAutoBatchClientFromURL(rawurl string, batch AutoBatchOptions, opts ...ClientOption) (*Client, error) {
	base, err := NewClientFromURL(rawurl, opts...)
	if err != nil {
		return nil, err
	}
	return newAutoBatchClient(base, batch), nil
}

func newAutoBatchClient(base *Client, batch AutoBatchOptions) *Client {
	exec := NewAutoBatchExecutor(base, batch)
	client := NewClientWithExecutor(exec)
	client.codec = base.codec
	client.closer = func() error {
		autoErr := exec.Close()
		baseErr := base.Close()
		return errors.Join(autoErr, baseErr)
	}
	return client
}

// Do sends one command with the next batch and waits for its own reply. One
// failing command does not fail the others. When ctx ends first, Do returns at
// once, but the command may still be sent.
//
//	batches := ferricstore.NewAutoBatchExecutor(client, ferricstore.AutoBatchOptions{})
//	defer batches.Close()
//	total, err := batches.Do(ctx, "INCRBY", "revenue:2026-12", 4_200)
func (e *AutoBatchExecutor) Do(ctx context.Context, args ...any) (any, error) {
	value, _, err := e.doWithState(ctx, args...)
	return value, err
}

func (e *AutoBatchExecutor) doWithState(ctx context.Context, args ...any) (any, bool, error) {
	return e.doTypedWithState(ctx, true, args...)
}

func (e *AutoBatchExecutor) doTypedWithState(
	ctx context.Context,
	allowQueued bool,
	args ...any,
) (any, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := validateCommandArgs(args); err != nil {
		return nil, false, err
	}
	if isBlockingCommand(args) {
		return e.executeBlockingCommandDirect(ctx, allowQueued, args)
	}
	result, err := e.submitWithQueuePolicy(ctx, args, allowQueued)
	if err != nil {
		return nil, false, err
	}
	select {
	case result := <-result:
		value, queued := unwrapTypedCommandState(result.value)
		return value, queued, result.err
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
}

// Close sends the commands that still wait, for up to ShutdownTimeout, and
// refuses new ones. It returns the error of that last batch, and does not close
// the client behind it.
func (e *AutoBatchExecutor) Close() error {
	e.closeOnce.Do(func() {
		e.submitMu.Lock()
		e.isClosed.Store(true)
		close(e.closed)
		e.submitMu.Unlock()
	})
	<-e.done
	e.closeErrMu.Lock()
	defer e.closeErrMu.Unlock()
	return e.closeErr
}

func (e *AutoBatchExecutor) loop(opt AutoBatchOptions) {
	defer close(e.done)
	maxSize, flushInterval := opt.MaxSize, opt.FlushInterval
	timer := time.NewTimer(flushInterval)
	if !timer.Stop() {
		<-timer.C
	}
	timerActive := false
	batch := make([]autoBatchRequest, 0, maxSize)

	startTimer := func() {
		if !timerActive {
			timer.Reset(flushInterval)
			timerActive = true
		}
	}
	stopTimer := func() {
		if timerActive {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timerActive = false
		}
	}
	flush := func(ctx context.Context) error {
		if len(batch) == 0 {
			return nil
		}
		stopTimer()
		err := e.flush(ctx, batch)
		batch = batch[:0]
		if err != nil && e.isClosed.Load() {
			e.setCloseError(err)
		}
		return err
	}
	drainAndFlush := func() {
		ctx, cancel := context.WithTimeout(context.Background(), opt.ShutdownTimeout)
		defer cancel()
		defer func() {
			if err := e.waitForPipeline(ctx); err != nil {
				e.setCloseError(err)
			}
		}()
		var terminalErr error
		for {
			select {
			case request := <-e.requests:
				e.queueSlots <- struct{}{}
				if request.isFlushRequest() {
					if terminalErr != nil {
						request.result <- autoBatchResult{err: terminalErr}
						continue
					}
					err := flush(ctx)
					request.result <- autoBatchResult{err: err}
					if err != nil && ctx.Err() != nil {
						terminalErr = ctx.Err()
					}
					continue
				}
				if terminalErr != nil {
					request.result <- autoBatchResult{err: terminalErr}
					continue
				}
				batch = append(batch, request)
				if len(batch) >= maxSize {
					if err := flush(ctx); err != nil && ctx.Err() != nil {
						terminalErr = ctx.Err()
					}
				}
			default:
				if terminalErr != nil {
					e.failRemaining(batch, terminalErr)
					batch = batch[:0]
					return
				}
				_ = flush(ctx)
				return
			}
		}
	}
	flushRegular := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), opt.FlushTimeout)
		defer cancel()
		return flush(ctx)
	}

	for {
		if len(batch) == 0 {
			select {
			case request := <-e.requests:
				e.queueSlots <- struct{}{}
				if request.isFlushRequest() {
					request.result <- autoBatchResult{err: flushRegular()}
					continue
				}
				batch = append(batch, request)
				startTimer()
				if len(batch) >= maxSize {
					_ = flushRegular()
				}
			case <-e.closed:
				drainAndFlush()
				return
			}
			continue
		}

		select {
		case request := <-e.requests:
			e.queueSlots <- struct{}{}
			if request.isFlushRequest() {
				request.result <- autoBatchResult{err: flushRegular()}
				continue
			}
			batch = append(batch, request)
			if len(batch) >= maxSize {
				_ = flushRegular()
			}
		case <-timer.C:
			timerActive = false
			_ = flushRegular()
		case <-e.closed:
			drainAndFlush()
			return
		}
	}
}

func (e *AutoBatchExecutor) flush(ctx context.Context, batch []autoBatchRequest) error {
	active := make([]autoBatchRequest, 0, len(batch))
	for _, request := range batch {
		select {
		case <-request.ctx.Done():
			request.result <- autoBatchResult{err: request.ctx.Err()}
			continue
		default:
		}
		active = append(active, request)
	}
	if len(active) == 0 {
		return nil
	}
	if err := e.acquirePipelineSlot(ctx); err != nil {
		for _, request := range active {
			request.result <- autoBatchResult{err: err}
		}
		return err
	}
	type pipelineResult struct {
		results []pipelineItemResult
		err     error
	}
	resultCh := make(chan pipelineResult, 1)
	go func() {
		defer func() { e.pipelineSlot <- struct{}{} }()
		results, err := e.executeAutoBatchRequests(ctx, active)
		resultCh <- pipelineResult{results: results, err: err}
	}()
	var results []pipelineItemResult
	var err error
	select {
	case result := <-resultCh:
		results, err = result.results, result.err
	case <-ctx.Done():
		err = ctx.Err()
	case <-e.closed:
		timer := time.NewTimer(e.shutdownTimeout)
		defer timer.Stop()
		select {
		case result := <-resultCh:
			results, err = result.results, result.err
		case <-ctx.Done():
			err = ctx.Err()
		case <-timer.C:
			err = context.DeadlineExceeded
		}
	}
	if err != nil {
		for _, request := range active {
			request.result <- autoBatchResult{err: err}
		}
		return err
	}
	if len(results) != len(active) {
		err = fmt.Errorf("ferricstore autobatch returned %d results for %d commands", len(results), len(active))
		for _, request := range active {
			request.result <- autoBatchResult{err: err}
		}
		return err
	}
	for i, request := range active {
		request.result <- autoBatchResult{value: results[i].value, err: results[i].err}
	}
	return nil
}

func (e *AutoBatchExecutor) acquirePipelineSlot(ctx context.Context) error {
	select {
	case <-e.pipelineSlot:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-e.closed:
		timer := time.NewTimer(e.shutdownTimeout)
		defer timer.Stop()
		select {
		case <-e.pipelineSlot:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return context.DeadlineExceeded
		}
	}
}

func (e *AutoBatchExecutor) waitForPipeline(ctx context.Context) error {
	select {
	case <-e.pipelineSlot:
		e.pipelineSlot <- struct{}{}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *AutoBatchExecutor) failRemaining(batch []autoBatchRequest, err error) {
	for _, request := range batch {
		request.result <- autoBatchResult{err: err}
	}
}

func (e *AutoBatchExecutor) setCloseError(err error) {
	if err == nil {
		return
	}
	e.closeErrMu.Lock()
	if e.closeErr == nil {
		e.closeErr = err
	}
	e.closeErrMu.Unlock()
}
