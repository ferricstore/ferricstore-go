package ferricstore

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// drainServer claims each batch once, and remembers what became of every Flow.
type drainServer struct {
	mu           sync.Mutex
	batches      [][]string
	claiming     chan struct{}
	claimGate    chan struct{}
	releaseError string
	completeErr  error
	completed    []string
	retried      []string
	released     []string
	reasons      []string
	leases       []string
}

func (s *drainServer) Do(ctx context.Context, args ...any) (any, error) {
	name := asString(args[0])
	if name == "FLOW.CLAIM_DUE" && s.claimGate != nil {
		close(s.claiming)
		<-s.claimGate
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch name {
	case "FLOW.CLAIM_DUE":
		s.claimGate = nil
		if len(s.batches) == 0 {
			return []any{}, nil
		}
		records := make([]any, 0, len(s.batches[0]))
		for _, id := range s.batches[0] {
			records = append(records, claimedRecord(id, "lease", 1))
		}
		s.batches = s.batches[1:]
		return records, nil
	case "FLOW.STEP_CONTINUE":
		return claimedRecord(asString(args[1]), "renewed", 2), nil
	case "FLOW.COMPLETE":
		if s.completeErr != nil {
			return nil, s.completeErr
		}
		s.completed = append(s.completed, asString(args[1]))
		return "OK", nil
	case "FLOW.RELEASE":
		if s.releaseError != "" {
			return nil, &NativeError{Kind: "error", Value: s.releaseError}
		}
		s.released = append(s.released, asString(args[1]))
		s.leases = append(s.leases, asString(args[2]))
		s.reasons = append(s.reasons, optionValue(args, "REASON"))
		return "OK", nil
	case "FLOW.RETRY":
		s.retried = append(s.retried, asString(args[1]))
		return "OK", nil
	case "FLOW.COMPLETE_MANY", "FLOW.RELEASE_MANY":
		return s.many(name, args), nil
	}
	return nil, errors.New("unexpected command " + name)
}

func optionValue(args []any, name string) string {
	return asString(args[slices.IndexFunc(args, func(arg any) bool { return asString(arg) == name })+1])
}

func claimedRecord(id, lease string, fencing int64) map[string]any {
	return map[string]any{
		"id": id, "type": "t", "state": "running", "run_state": "queued", "partition_key": "p",
		"lease_token": lease, "fencing_token": fencing,
	}
}

func (s *drainServer) many(name string, args []any) any {
	items := args[slices.IndexFunc(args, func(arg any) bool { return asString(arg) == "ITEMS" })+1:]
	replies := make([]any, 0, len(items)/4)
	for ; len(items) > 0; items = items[4:] {
		id := asString(items[0])
		switch {
		case name == "FLOW.COMPLETE_MANY":
			s.completed = append(s.completed, id)
		case s.releaseError != "":
			replies = append(replies, []any{"error", s.releaseError})
			continue
		default:
			s.released = append(s.released, id)
			s.leases = append(s.leases, asString(items[2]))
			s.reasons = append(s.reasons, optionValue(args, "REASON"))
		}
		replies = append(replies, "OK")
	}
	return replies
}

func (s *drainServer) ids(list *[]string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	sorted := slices.Clone(*list)
	slices.Sort(sorted)
	return strings.Join(sorted, " ")
}

func (s *drainServer) expect(t *testing.T, completed, released string) {
	t.Helper()
	if got := s.ids(&s.completed); got != completed {
		t.Errorf("completed %q, want %q", got, completed)
	}
	if got := s.ids(&s.released); got != released {
		t.Errorf("released %q, want %q", got, released)
	}
	if got := s.ids(&s.retried); got != "" {
		t.Errorf("retried %q", got)
	}
}

func waitFor(t *testing.T, what string, check func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !check(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func drainQueue(server *drainServer, concurrency int, handler QueueHandler) *QueueWorkerHandle {
	client := NewClientWithExecutor(server)
	return NewQueueClient(client).Queue("t").Worker("w", handler, WorkerOptions{Concurrency: concurrency}).
		Start(context.Background(), time.Millisecond)
}

func TestDrainReleasesWhatDidNotStartWhileHandlersRun(t *testing.T) {
	server := &drainServer{batches: [][]string{{"a", "b", "c", "d"}}}
	started := make(chan string, 4)
	gate := make(chan struct{})
	handle := drainQueue(server, 2, func(_ context.Context, job FlowRecord) error {
		started <- job.ID
		<-gate
		return nil
	})
	<-started
	<-started
	type answer struct {
		result QueueWorkerResult
		err    error
	}
	drained := make(chan answer)
	go func() {
		result, err := handle.Drain(DrainOptions{Reason: "deploy"})
		drained <- answer{result, err}
	}()
	waitFor(t, "the release", func() bool { return server.ids(&server.released) == "c d" })
	server.expect(t, "", "c d")
	close(gate)
	got := <-drained
	if got.err != nil || got.result.Completed != 2 || got.result.Released != 2 || got.result.Claimed != 4 {
		t.Fatalf("drained %+v, err %v", got.result, got.err)
	}
	server.expect(t, "a b", "c d")
	if server.ids(&server.reasons) != "deploy deploy" {
		t.Fatalf("reasons %v", server.reasons)
	}
}

func TestDrainOutOfTimeCancelsAndReleasesWhatRuns(t *testing.T) {
	for _, heeds := range []bool{true, false} {
		server := &drainServer{batches: [][]string{{"a", "b", "c"}}}
		running := make(chan struct{})
		gate := make(chan struct{})
		ended := make(chan struct{})
		handle := drainQueue(server, 1, func(ctx context.Context, job FlowRecord) error {
			if job.ID == "b" {
				defer close(ended)
				close(running)
				<-ctx.Done()
				if !heeds {
					<-gate
					return nil
				}
				return ctx.Err()
			}
			return nil
		})
		<-running
		waitFor(t, "the first completion", func() bool { return server.ids(&server.completed) == "a" })
		result, err := handle.Drain(DrainOptions{Timeout: 10 * time.Millisecond})
		if err != nil || result.Completed != 1 || result.Released != 2 {
			t.Fatalf("heeds=%v: drained %+v, err %v", heeds, result, err)
		}
		close(gate)
		<-ended
		time.Sleep(5 * time.Millisecond)
		server.expect(t, "a", "b c")
	}
}

func TestDrainReleasesAClaimThatAnswersLate(t *testing.T) {
	server := &drainServer{batches: [][]string{{"a", "b"}}, claiming: make(chan struct{}), claimGate: make(chan struct{})}
	gate := server.claimGate
	handle := drainQueue(server, 1, func(context.Context, FlowRecord) error {
		t.Error("a handler started during the drain")
		return nil
	})
	<-server.claiming
	time.AfterFunc(10*time.Millisecond, func() { close(gate) })
	result, err := handle.Drain(DrainOptions{})
	if err != nil || result.Claimed != 2 || result.Released != 2 {
		t.Fatalf("drained %+v, err %v", result, err)
	}
	server.expect(t, "", "a b")
}

func TestDrainIgnoresALeaseThatIsGone(t *testing.T) {
	for message, surfaces := range map[string]bool{
		"ERR stale flow lease": false, "ERR flow not found": false, "ERR flow wrong state": false,
		"ERR unknown command 'FLOW.RELEASE_MANY'": true,
	} {
		server := &drainServer{batches: [][]string{{"a", "b"}}, releaseError: message}
		running := make(chan struct{})
		handle := drainQueue(server, 1, func(context.Context, FlowRecord) error {
			close(running)
			time.Sleep(10 * time.Millisecond)
			return nil
		})
		<-running
		result, err := handle.Drain(DrainOptions{})
		if result.Released != 0 || result.Completed != 1 || (err != nil) != surfaces {
			t.Errorf("%s: drained %+v, err %v", message, result, err)
		}
	}
}

func TestDrainRefusesBadOptions(t *testing.T) {
	handle := drainQueue(&drainServer{}, 1, func(context.Context, FlowRecord) error { return nil })
	if _, err := handle.Drain(DrainOptions{Timeout: -1}); err == nil {
		t.Error("a negative timeout was accepted")
	}
	if _, err := handle.Drain(DrainOptions{Reason: strings.Repeat("x", 65)}); err == nil {
		t.Error("a reason over 64 bytes was accepted")
	}
	if _, err := handle.Drain(DrainOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := handle.Drain(DrainOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestQueueHandlerReleasesItsFlow(t *testing.T) {
	server := &drainServer{batches: [][]string{{"a", "b", "c"}}}
	worker := NewQueueClient(NewClientWithExecutor(server)).Queue("t").Worker("w", func(_ context.Context, job FlowRecord) error {
		if job.ID == "b" {
			return ReleaseWith("wrong model")
		}
		return nil
	}, WorkerOptions{ErrorPolicy: ErrorPolicyReturn})
	result, err := worker.RunOnce(context.Background())
	if err != nil || result.Completed != 2 || result.Released != 1 {
		t.Fatalf("result %+v, err %v", result, err)
	}
	server.expect(t, "a c", "b")
	if server.reasons[0] != "wrong model" {
		t.Fatalf("reasons %v", server.reasons)
	}
}

func drainWorkflow(server *drainServer, options WorkerOptions, handler WorkflowHandler) *WorkflowWorker {
	workflow := NewWorkflowClient(NewClientWithExecutor(server)).Workflow("t", "queued").
		State("queued", handler).State("ready", handler)
	return workflow.Worker("w", nil, options)
}

func TestWorkflowHandlerReleasesItsFlow(t *testing.T) {
	server := &drainServer{batches: [][]string{{"a", "b", "c"}}}
	result, err := drainWorkflow(server, WorkerOptions{}, func(_ context.Context, w WorkflowContext) (Outcome, error) {
		switch w.ID() {
		case "a":
			released := ReleaseWith("first")
			return &released, nil
		case "b":
			return nil, ReleaseWith("second")
		}
		return CompleteWith(nil), nil
	}).RunOnce(context.Background())
	if err != nil || result.Applied != 1 || result.Released != 2 {
		t.Fatalf("result %+v, err %v", result, err)
	}
	server.expect(t, "c", "a b")
	if server.ids(&server.reasons) != "first second" {
		t.Fatalf("reasons %v", server.reasons)
	}
}

func TestWorkflowDrainClaimsNoFurtherStates(t *testing.T) {
	server := &drainServer{batches: [][]string{{"a", "b"}, {"c"}}}
	running := make(chan struct{})
	gate := make(chan struct{})
	handle := drainWorkflow(server, WorkerOptions{}, func(context.Context, WorkflowContext) (Outcome, error) {
		close(running)
		<-gate
		return CompleteWith(nil), nil
	}).Start(context.Background(), time.Millisecond)
	<-running
	go func() {
		waitFor(t, "the release", func() bool { return server.ids(&server.released) == "b" })
		close(gate)
	}()
	result, err := handle.Drain(DrainOptions{})
	if err != nil || result.Applied != 1 || result.Released != 1 || result.Claimed != 2 {
		t.Fatalf("drained %+v, err %v", result, err)
	}
	server.expect(t, "a", "b")
}

func TestWorkflowDrainReleasesTheLeaseAStepRenewed(t *testing.T) {
	server := &drainServer{batches: [][]string{{"a"}}}
	running := make(chan struct{})
	handle := drainWorkflow(server, WorkerOptions{}, func(ctx context.Context, w WorkflowContext) (Outcome, error) {
		if _, err := w.Advance(ctx, "queued"); err != nil {
			t.Error(err)
		}
		close(running)
		<-ctx.Done()
		return nil, ctx.Err()
	}).Start(context.Background(), time.Millisecond)
	<-running
	result, err := handle.Drain(DrainOptions{Timeout: time.Millisecond})
	if err != nil || result.Released != 1 {
		t.Fatalf("drained %+v, err %v", result, err)
	}
	if server.ids(&server.leases) != "renewed" {
		t.Fatalf("released with lease %v", server.leases)
	}
}

func TestWorkflowDrainAfterAFailedOutcomeStillReleases(t *testing.T) {
	server := &drainServer{batches: [][]string{{"a", "b", "c"}}, completeErr: errors.New("lost")}
	running := make(chan struct{})
	handle := drainWorkflow(server, WorkerOptions{Concurrency: 2}, func(ctx context.Context, w WorkflowContext) (Outcome, error) {
		if w.ID() == "b" {
			close(running)
			<-ctx.Done()
		}
		return CompleteWith(nil), nil
	}).Start(context.Background(), time.Millisecond)
	<-running
	result, err := handle.Drain(DrainOptions{Timeout: 20 * time.Millisecond})
	if err == nil || !strings.Contains(err.Error(), "lost") {
		t.Fatalf("drained %+v, err %v", result, err)
	}
	if got := server.ids(&server.released); !strings.Contains(got, "b") || result.Released != len(strings.Fields(got)) {
		t.Fatalf("released %q, result %+v", got, result)
	}
}
