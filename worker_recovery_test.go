package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// flowServer answers workers as a server does: it gives each Flow to one worker
// for as long as its lease, and refuses a lease that is over.
type flowServer struct {
	mu       sync.Mutex
	calls    [][]any
	waiting  []string
	maxClaim int
	answer   func(args []any) (value any, err error, handled bool)
}

func (s *flowServer) acquireCommandSession(context.Context, ...any) (commandSession, error) {
	return &executorCommandSession{exec: s}, nil
}

func (s *flowServer) Do(_ context.Context, args ...any) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, slices.Clone(args))
	if s.answer != nil {
		if value, err, handled := s.answer(args); handled {
			return value, err
		}
	}
	switch commandName(args) {
	case "FLOW.CLAIM_DUE":
		limit := int(asInt64(args[indexOf(args, "LIMIT")+1]))
		if s.maxClaim > 0 && limit > s.maxClaim {
			return nil, NativeError{Status: nativeStatusError, Value: map[string]any{
				"code": "GOVERNANCE_LIMIT_EXCEEDED", "message": "ERR limit exceeded", "limit": int64(s.maxClaim + 1),
			}}
		}
		count := min(limit, len(s.waiting))
		claimed := make([]any, 0, count)
		for _, id := range s.waiting[:count] {
			claimed = append(claimed, map[string]any{
				"id": id, "type": "email", "state": "running", "run_state": "queued", "partition_key": "p",
				"lease_token": "lease-" + id, "fencing_token": int64(1),
			})
		}
		s.waiting = s.waiting[count:]
		return claimed, nil
	case "FLOW.EXTEND_LEASE":
		return map[string]any{
			"id": args[1], "type": "email", "state": "running", "run_state": "queued", "partition_key": "p",
			"lease_token": args[2], "fencing_token": int64(1),
		}, nil
	default:
		return []byte("OK"), nil
	}
}

func (s *flowServer) sent(command string) [][]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	var calls [][]any
	for _, call := range s.calls {
		if commandName(call) == command {
			calls = append(calls, call)
		}
	}
	return calls
}

// watchedLogger keeps what a worker says.
type watchedLogger struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *watchedLogger) Write(line []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(line)
}

func (l *watchedLogger) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

func watchLogger() (*slog.Logger, *watchedLogger) {
	lines := &watchedLogger{}
	return slog.New(slog.NewTextHandler(lines, nil)), lines
}

func staleLease() error { return NativeError{Status: nativeStatusError, Value: "ERR stale flow lease"} }

func emails(server *flowServer, options WorkerOptions, handler QueueHandler) *QueueWorker {
	return NewQueueClient(NewClientWithExecutor(server)).Queue("email").Worker("mailer-1", handler, options)
}

func TestWorkersExtendTheirLeasesWhileHandlersWork(t *testing.T) {
	server := &flowServer{waiting: []string{"a", "b"}}
	worker := emails(server, WorkerOptions{LeaseMS: 60}, func(context.Context, FlowRecord) error {
		time.Sleep(100 * time.Millisecond)
		return nil
	})
	result, err := worker.RunOnce(context.Background())
	if err != nil || result.Completed != 2 || result.Lost != 0 {
		t.Fatalf("result = %+v, %v", result, err)
	}
	extended := map[string]int{}
	for _, call := range server.sent("FLOW.EXTEND_LEASE") {
		extended[asString(call[1])]++
		if got := asInt64(call[indexOf(call, "LEASE_MS")+1]); got != 60 {
			t.Fatalf("extended for %d ms, want 60", got)
		}
	}
	// "b" waits for the handler of "a", and is held all the same.
	if extended["a"] < 2 || extended["b"] < 4 {
		t.Fatalf("extensions = %v", extended)
	}
	// One that was on its way when the work ended may still arrive: the server
	// refuses it. After that there are no more, where one was due each 20 ms.
	time.Sleep(20 * time.Millisecond)
	settled := len(server.sent("FLOW.EXTEND_LEASE"))
	if late := settled - extended["a"] - extended["b"]; late > 1 {
		t.Fatalf("%d extensions were on their way when the work was done", late)
	}
	time.Sleep(100 * time.Millisecond)
	if after := len(server.sent("FLOW.EXTEND_LEASE")); after != settled {
		t.Fatalf("%d extensions after the work was done", after-settled)
	}
}

func TestWorkersCanLetTheirLeasesRunOut(t *testing.T) {
	server := &flowServer{waiting: []string{"a"}}
	worker := emails(server, WorkerOptions{LeaseMS: 30, LeaseRenewal: Bool(false)}, func(context.Context, FlowRecord) error {
		time.Sleep(60 * time.Millisecond)
		return nil
	})
	if _, err := worker.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls := server.sent("FLOW.EXTEND_LEASE"); len(calls) != 0 {
		t.Fatalf("extensions = %v", calls)
	}
}

func TestAnExtensionThatFailsIsAskedForAgain(t *testing.T) {
	asked := 0
	server := &flowServer{waiting: []string{"a"}}
	server.answer = func(args []any) (any, error, bool) {
		if commandName(args) != "FLOW.EXTEND_LEASE" {
			return nil, nil, false
		}
		asked++
		return nil, io.ErrUnexpectedEOF, asked <= 2
	}
	worker := emails(server, WorkerOptions{LeaseMS: 30}, func(context.Context, FlowRecord) error {
		time.Sleep(80 * time.Millisecond)
		return nil
	})
	result, err := worker.RunOnce(context.Background())
	if err != nil || result.Completed != 1 {
		t.Fatalf("result = %+v, %v", result, err)
	}
	if calls := len(server.sent("FLOW.EXTEND_LEASE")); calls < 4 {
		t.Fatalf("asked %d times", calls)
	}
}

func TestAJobThatAnotherWorkerTookIsNotStarted(t *testing.T) {
	server := &flowServer{waiting: []string{"a", "b"}}
	server.answer = func(args []any) (any, error, bool) {
		refused := commandName(args) == "FLOW.EXTEND_LEASE" && asString(args[1]) == "b"
		return nil, staleLease(), refused
	}
	logger, lines := watchLogger()
	var handled []string
	worker := emails(server, WorkerOptions{LeaseMS: 30, Logger: logger}, func(_ context.Context, job FlowRecord) error {
		handled = append(handled, job.ID)
		time.Sleep(60 * time.Millisecond)
		return nil
	})
	result, err := worker.RunOnce(context.Background())
	if err != nil || result.Claimed != 2 || result.Completed != 1 || result.Lost != 1 {
		t.Fatalf("result = %+v, %v", result, err)
	}
	if !slices.Equal(handled, []string{"a"}) {
		t.Fatalf("handled %v", handled)
	}
	refusals := 0
	for _, call := range server.sent("FLOW.EXTEND_LEASE") {
		if asString(call[1]) == "b" {
			refusals++
		}
	}
	if refusals != refusalsOfLostLease {
		t.Fatalf("asked %d times for a lease that is gone", refusals)
	}
	if !strings.Contains(lines.String(), "no longer held") {
		t.Fatalf("log = %q", lines)
	}
}

func TestARefusedJobDoesNotCostTheOthersTheirOutcome(t *testing.T) {
	server := &flowServer{waiting: []string{"a", "b", "c"}}
	server.answer = func(args []any) (any, error, bool) {
		return []any{"OK", []any{"error", "ERR stale flow lease"}, "OK"}, nil, commandName(args) == "FLOW.COMPLETE_MANY"
	}
	logger, _ := watchLogger()
	worker := emails(server, WorkerOptions{Concurrency: 3, Logger: logger}, func(context.Context, FlowRecord) error { return nil })
	result, err := worker.RunOnce(context.Background())
	if err != nil || result.Completed != 2 || result.Lost != 1 {
		t.Fatalf("result = %+v, %v", result, err)
	}
	if call := server.sent("FLOW.COMPLETE_MANY")[0]; indexOf(call, "INDEPENDENT") < 0 {
		t.Fatalf("one stale lease refuses the whole batch: %v", call)
	}
}

func TestAWorkerSettlesTheOthersBeforeItReturnsARefusal(t *testing.T) {
	server := &flowServer{waiting: []string{"a", "b"}}
	server.answer = func(args []any) (any, error, bool) {
		refused := commandName(args) == "FLOW.RETRY" && asString(args[1]) == "a"
		return nil, NativeError{Status: nativeStatusError, Value: "ERR flow error is too large"}, refused
	}
	worker := emails(server, WorkerOptions{}, func(context.Context, FlowRecord) error { return errors.New("down") })
	result, err := worker.RunOnce(context.Background())
	if err == nil || !strings.Contains(err.Error(), "too large") || result.Retried != 1 {
		t.Fatalf("result = %+v, %v", result, err)
	}
}

func TestWorkersGoOnWhenTheServerIsBack(t *testing.T) {
	server := &flowServer{waiting: []string{"a"}}
	lost := 0
	server.answer = func(args []any) (any, error, bool) {
		if commandName(args) != "FLOW.CLAIM_DUE" || len(server.waiting) > 0 || lost >= 3 {
			return nil, nil, false
		}
		lost++
		if lost == 3 {
			server.waiting = []string{"b"}
		}
		return nil, &net.OpError{Op: "dial", Err: errors.New("connection refused")}, true
	}
	logger, lines := watchLogger()
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	var handled []string
	worker := emails(server, WorkerOptions{Logger: logger}, func(_ context.Context, job FlowRecord) error {
		handled = append(handled, job.ID)
		if job.ID == "b" {
			defer stop()
		}
		return nil
	})
	started := time.Now()
	if _, err := worker.RunForever(ctx, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(handled, []string{"a", "b"}) {
		t.Fatalf("handled %v", handled)
	}
	if waited := time.Since(started); waited < 650*time.Millisecond {
		t.Fatalf("waited %v; want 100, 200 and 400 milliseconds", waited)
	}
	if count := strings.Count(lines.String(), "lost the server"); count != 3 {
		t.Fatalf("log = %q", lines)
	}
}

func TestWorkersEndWhenGoingOnDoesNotHelp(t *testing.T) {
	refused := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	tests := map[string]struct {
		waiting []string
		err     error
	}{
		"a server that was never reached": {err: refused},
		"a wrong password":                {waiting: []string{"a"}, err: NativeError{Status: nativeStatusAuth, Value: "WRONGPASS"}},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			server := &flowServer{waiting: test.waiting}
			server.answer = func(args []any) (any, error, bool) {
				return nil, test.err, commandName(args) == "FLOW.CLAIM_DUE" && len(server.waiting) == 0
			}
			worker := emails(server, WorkerOptions{}, func(context.Context, FlowRecord) error { return nil })
			_, err := worker.Start(context.Background(), time.Millisecond).Join()
			if err == nil || !strings.Contains(err.Error(), test.err.Error()) {
				t.Fatalf("the worker ended with %v", err)
			}
		})
	}
	t.Run("the error of a handler with ErrorPolicyReturn", func(t *testing.T) {
		server := &flowServer{waiting: []string{"a", "b"}}
		worker := emails(server, WorkerOptions{ErrorPolicy: ErrorPolicyReturn}, func(context.Context, FlowRecord) error {
			return io.EOF // must not be taken for a lost connection
		})
		if _, err := worker.RunForever(context.Background(), time.Millisecond); !errors.Is(err, io.EOF) {
			t.Fatalf("the worker ended with %v", err)
		}
	})
}

func TestWorkersKeepToARunningLimit(t *testing.T) {
	server := &flowServer{waiting: []string{"a", "b", "c"}, maxClaim: 1}
	worker := emails(server, WorkerOptions{BatchSize: 10}, func(context.Context, FlowRecord) error { return nil })
	result, err := worker.RunOnce(context.Background())
	if err != nil || result.Claimed != 1 || result.ClaimCalls != 3 {
		t.Fatalf("result = %+v, %v", result, err)
	}
	var limits []int64
	for _, call := range server.sent("FLOW.CLAIM_DUE") {
		limits = append(limits, asInt64(call[indexOf(call, "LIMIT")+1]))
	}
	if !slices.Equal(limits, []int64{10, 2, 1}) {
		t.Fatalf("asked for %v", limits)
	}

	server.maxClaim = 0
	server.answer = func(args []any) (any, error, bool) {
		return nil, NativeError{Status: nativeStatusError, Value: map[string]any{"code": "GOVERNANCE_LIMIT_EXCEEDED"}},
			commandName(args) == "FLOW.CLAIM_DUE"
	}
	if result, err := worker.RunOnce(context.Background()); err != nil || result.Claimed != 0 {
		t.Fatalf("no room at all: %+v, %v", result, err)
	}
}

func TestAnOutcomeThatCannotBeStoredFailsTheFlow(t *testing.T) {
	server := &flowServer{waiting: []string{"a", "b"}}
	workflow := NewWorkflowClient(NewClientWithExecutor(server, WithCodec(JSONCodec{}))).Workflow("email", "queued")
	workflow.State("queued", func(_ context.Context, w WorkflowContext) (Outcome, error) {
		if w.ID() == "a" {
			return CompleteWith(func() {}), nil
		}
		return CompleteWith("sent"), nil
	})
	result, err := workflow.Worker("w", nil, WorkerOptions{}).RunOnce(context.Background())
	if err != nil || result.Applied != 2 {
		t.Fatalf("result = %+v, %v", result, err)
	}
	failed := server.sent("FLOW.FAIL")
	if len(failed) != 1 || !strings.Contains(asString(failed[0][indexOf(failed[0], "ERROR")+1]), "cannot be stored") {
		t.Fatalf("FLOW.FAIL = %v", failed)
	}
	if completed := server.sent("FLOW.COMPLETE"); len(completed) != 1 || completed[0][1] != "b" {
		t.Fatalf("FLOW.COMPLETE = %v", completed)
	}
}

func TestAWorkflowStepHoldsTheFlowForTheLeaseOfItsWorker(t *testing.T) {
	server := &flowServer{waiting: []string{"a"}}
	server.answer = func(args []any) (any, error, bool) {
		return []any{args[1], "p", "lease-2", int64(2)}, nil, commandName(args) == "FLOW.STEP_CONTINUE"
	}
	workflow := NewWorkflowClient(NewClientWithExecutor(server)).Workflow("email", "queued")
	workflow.State("queued", func(ctx context.Context, w WorkflowContext) (Outcome, error) {
		step, err := w.Step(ctx, "send", func() (any, error) { return "sent", nil }, "sent")
		if err != nil {
			return nil, err
		}
		return step.OutcomeOr(CompleteWith(nil)), nil
	})
	if _, err := workflow.Worker("w", nil, WorkerOptions{LeaseMS: 120_000}).RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, command := range []string{"FLOW.EXTEND_LEASE", "FLOW.STEP_CONTINUE"} {
		call := server.sent(command)[0]
		if got := asInt64(call[indexOf(call, "LEASE_MS")+1]); got != 120_000 {
			t.Errorf("%s holds the Flow for %d ms, want 120,000", command, got)
		}
	}
}

func TestWorkersAskForNamedValues(t *testing.T) {
	server := &flowServer{waiting: []string{"a"}}
	workflow := NewWorkflowClient(NewClientWithExecutor(server)).Workflow("email", "queued")
	workflow.State("queued", func(context.Context, WorkflowContext) (Outcome, error) { return CompleteWith(nil), nil })
	if _, err := workflow.Worker("w", nil, WorkerOptions{ClaimValues: []string{"address"}}).RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if call := server.sent("FLOW.CLAIM_DUE")[0]; indexOf(call, "address") < 0 {
		t.Fatalf("claim = %v", call)
	}
}

func TestLostTheServer(t *testing.T) {
	tests := []struct {
		err  error
		lost bool
	}{
		{err: nil},
		{err: errNativeConnectionUnavailable, lost: true},
		{err: fmt.Errorf("FLOW.CLAIM_DUE: %w", net.ErrClosed), lost: true},
		{err: context.DeadlineExceeded, lost: true},
		{err: NativeError{Status: nativeStatusBusy}, lost: true},
		{err: NativeError{Status: nativeStatusError, Value: map[string]any{"retryable": true}}, lost: true},
		{err: NativeError{Status: nativeStatusError, Value: "ERR syntax error"}},
		{err: NativeError{Status: nativeStatusError, Value: map[string]any{"code": "GOVERNANCE_UNAVAILABLE"}}, lost: true},
		{err: &HTTPError{Code: "transport", Cause: io.EOF}, lost: true},
		{err: &HTTPError{StatusCode: 503}, lost: true},
		{err: &HTTPError{StatusCode: 401}},
		{err: &HTTPError{Code: "closed"}},
		{err: errors.Join(io.EOF, staleLease())},
		{err: errors.Join(io.EOF, context.DeadlineExceeded), lost: true},
	}
	for _, test := range tests {
		if got := lostTheServer(test.err); got != test.lost {
			t.Errorf("lostTheServer(%v) = %v", test.err, got)
		}
	}
}
