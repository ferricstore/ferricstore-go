package ferricstore

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAuditSetPolicyRetentionCompatCommandExecVsStructured(t *testing.T) {
	retentionReply := map[string]any{
		"type":       "order",
		"generation": int64(1),
		"retention":  map[string]any{"ttl_ms": int64(61_000), "history_max_events": int64(250)},
	}

	t.Run("type-level retention alone uses COMMAND_EXEC on native and HTTP", func(t *testing.T) {
		expectedGen := int64(0)
		opt := PolicyOptions{
			ExpectedGeneration: &expectedGen,
			RetentionTTLMS:     61_000,
			HistoryMaxEvents:   250,
		}
		exec := &fakeExecutor{value: retentionReply}
		if _, err := NewClientWithExecutor(exec).SetPolicy(context.Background(), "order", opt); err != nil {
			t.Fatalf("SetPolicy retention alone failed: %v", err)
		}
		command, err := buildNativeCommand(exec.calls[0])
		if err != nil {
			t.Fatal(err)
		}
		if command.opcode != nativeOpCommandExec {
			t.Fatalf("native opcode = %#x, want COMMAND_EXEC (%#x) for 0.11.4-0.12.26 compatibility",
				command.opcode, nativeOpCommandExec)
		}
		if command.replayPolicy != nativeReplayNever {
			t.Fatalf("replayPolicy = %v, want nativeReplayNever for CAS", command.replayPolicy)
		}

		// Over HTTP, COMMAND_EXEC must carry command="COMMAND_EXEC" matching opcode 0x0100.
		var received map[string]any
		httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			var req struct {
				Commands []json.RawMessage `json:"commands"`
			}
			_ = json.Unmarshal(body, &req)
			_ = json.Unmarshal(req.Commands[0], &received)
			w.Header().Set("Content-Type", "application/json")
			resp, _ := json.Marshal(map[string]any{
				"encoding": httpBinaryEncoding,
				"results":  []any{map[string]any{"status": "ok", "value": retentionReply}},
			})
			_, _ = w.Write(resp)
		}))
		defer httpServer.Close()

		httpExec, err := NewHTTPExecutorFromURL(httpServer.URL)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = httpExec.Close() }()
		if _, err := NewClientWithExecutor(httpExec).SetPolicy(context.Background(), "order", opt); err != nil {
			t.Fatalf("HTTP SetPolicy retention alone failed: %v", err)
		}
		if received["command"] != "COMMAND_EXEC" || int(received["opcode"].(float64)) != nativeOpCommandExec {
			t.Fatalf("HTTP descriptor = %#v, want command=COMMAND_EXEC opcode=%#x", received, nativeOpCommandExec)
		}
	})

	t.Run("type-level retention with MaxRunning or MaxReleases uses 0x021E with retention map", func(t *testing.T) {
		maxReleases := int64(7)
		cases := []struct {
			name  string
			opt   PolicyOptions
			reply map[string]any
		}{
			{
				name: "MaxRunning",
				opt: PolicyOptions{
					RetentionTTLMS: 61_000,
					StatePolicies:  map[string]FlowStatePolicy{"charge": {MaxRunning: 3}},
				},
				reply: map[string]any{
					"type": "order", "generation": int64(2),
					"retention": map[string]any{"ttl_ms": int64(61_000)},
					"states": map[string]any{
						"charge": map[string]any{
							"mode":       "parallel",
							"governance": map[string]any{"limits": map[string]any{"running": map[string]any{"limit": int64(3)}}},
						},
					},
				},
			},
			{
				name: "MaxReleases",
				opt: PolicyOptions{
					RetentionTTLMS: 61_000,
					MaxReleases:    &maxReleases,
				},
				reply: map[string]any{
					"type": "order", "generation": int64(2),
					"max_releases": int64(7),
					"retention":    map[string]any{"ttl_ms": int64(61_000)},
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				exec := &fakeExecutor{value: tc.reply}
				if _, err := NewClientWithExecutor(exec).SetPolicy(context.Background(), "order", tc.opt); err != nil {
					t.Fatal(err)
				}
				command, err := buildNativeCommand(exec.calls[0])
				if err != nil {
					t.Fatal(err)
				}
				if command.opcode != nativeOpFlowPolicySet {
					t.Fatalf("opcode = %#x, want %#x", command.opcode, nativeOpFlowPolicySet)
				}
				payload := command.payload.(map[string]any)
				if !reflect.DeepEqual(payload["retention"], map[string]any{"ttl_ms": int64(61_000)}) {
					t.Fatalf("payload retention = %#v", payload["retention"])
				}
			})
		}
	})
}

func TestAuditLeaseRenewalPreservesSharedTCPConnectionAndBoundsStuckStop(t *testing.T) {
	t.Run("delayed ExtendLease does not drop shared TCP connection", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = listener.Close() }()

		var connections atomic.Int32
		var extensions atomic.Int32
		var nextID atomic.Int32
		go func() {
			for {
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				connections.Add(1)
				go func(c net.Conn) {
					defer func() { _ = c.Close() }()
					reader, writer := bufio.NewReader(c), bufio.NewWriter(c)
					var writeMu sync.Mutex
					startup, err := readNativeRequestFrame(reader)
					if err != nil {
						return
					}
					if writeNativeTestResponse(writer, startup, nativeStatusOK, map[string]any{}) != nil {
						return
					}
					for {
						frame, err := readNativeRequestFrame(reader)
						if err != nil {
							return
						}
						switch frame.opcode {
						case nativeOpFlowClaimDue:
							n := nextID.Add(1)
							writeMu.Lock()
							_ = writeNativeTestResponse(writer, frame, nativeStatusOK, []any{map[string]any{
								"id": "job-" + asString(n), "type": "email", "state": "running",
								"partition_key": "p", "lease_token": "l1", "fencing_token": int64(1),
							}})
							writeMu.Unlock()
						case nativeOpFlowExtendLease:
							extensions.Add(1)
							go func(f nativeFrame) {
								time.Sleep(10 * time.Millisecond)
								writeMu.Lock()
								_ = writeNativeTestResponse(writer, f, nativeStatusOK, []byte("OK"))
								writeMu.Unlock()
							}(frame)
						default:
							writeMu.Lock()
							_ = writeNativeTestResponse(writer, frame, nativeStatusOK, []byte("OK"))
							writeMu.Unlock()
						}
					}
				}(conn)
			}
		}()

		exec := NewNativeExecutor(listener.Addr().String(), WithNativeTimeout(2*time.Second), WithNativeHeartbeat(0, 0))
		defer func() { _ = exec.Close() }()
		worker := NewQueueClient(NewClientWithExecutor(exec)).Queue("email").Worker("w", func(context.Context, FlowRecord) error {
			time.Sleep(18 * time.Millisecond)
			return nil
		}, WorkerOptions{LeaseMS: 30, BatchSize: 1})

		for i := range 5 {
			res, err := worker.RunOnce(context.Background())
			if err != nil || res.Completed != 1 {
				t.Fatalf("batch %d: result=%+v err=%v", i, res, err)
			}
		}
		if got := extensions.Load(); got == 0 {
			t.Fatal("expected at least one FLOW.EXTEND_LEASE during delayed batches")
		}
		if got := connections.Load(); got != 1 {
			t.Fatalf("TCP connections opened = %d, want 1 (in-flight ExtendLease must not tear down shared connection)", got)
		}
	})

	t.Run("stuck ExtendLease is bounded by stop wait cap without canceling RPC context", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		defer close(release)
		var once sync.Once
		var canceled atomic.Bool

		server := &flowServer{waiting: []string{"a"}}
		exec := &stuckExtendExecutor{
			flowServer: server,
			onExtend: func(ctx context.Context) (any, error) {
				once.Do(func() { close(started) })
				select {
				case <-ctx.Done():
					canceled.Store(true)
					return nil, ctx.Err()
				case <-release:
					return []byte("OK"), nil
				}
			},
		}
		var handlerDone time.Time
		worker := NewQueueClient(NewClientWithExecutor(exec)).Queue("email").Worker("w", func(context.Context, FlowRecord) error {
			<-started
			handlerDone = time.Now()
			return nil
		}, WorkerOptions{LeaseMS: 900})

		res, err := worker.RunOnce(context.Background())
		elapsed := time.Since(handlerDone)
		if err != nil || res.Completed != 1 {
			t.Fatalf("result=%+v err=%v", res, err)
		}
		if elapsed > 600*time.Millisecond {
			t.Fatalf("stop() took %v waiting on stuck ExtendLease, want bounded wait (~%v)", elapsed, leaseStopWaitCap)
		}
		if canceled.Load() {
			t.Fatal("stop() canceled stuck ExtendLease context")
		}
	})
}

type stuckExtendExecutor struct {
	flowServer *flowServer
	onExtend   func(context.Context) (any, error)
}

func (e *stuckExtendExecutor) Do(ctx context.Context, args ...any) (any, error) {
	if commandName(args) == "FLOW.EXTEND_LEASE" {
		return e.onExtend(ctx)
	}
	return e.flowServer.Do(ctx, args...)
}

func TestAuditWorkflowRunForeverContinuesAfterInvalidFIFOOutcome(t *testing.T) {
	server := &flowServer{waiting: []string{"bad-fifo", "good-order"}}
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	server.answer = func(args []any) (any, error, bool) {
		if commandName(args) == "FLOW.COMPLETE" && asString(args[1]) == "good-order" {
			stop()
		}
		return nil, nil, false
	}
	wf := NewWorkflowClient(NewClientWithExecutor(server)).Workflow("order", "queued")

	wf.State("queued", func(_ context.Context, w WorkflowContext) (Outcome, error) {
		if w.ID() == "bad-fifo" {
			return TransitionResult{ToState: "ready", Priority: Int64(1)}, nil
		}
		return CompleteWith("done"), nil
	})
	wf.State("ready", func(context.Context, WorkflowContext) (Outcome, error) {
		return CompleteWith("ready-done"), nil
	}, FlowStatePolicy{Mode: FlowStateModeFIFO})

	if _, err := wf.Worker("w", []string{"queued"}, WorkerOptions{BatchSize: 1}).RunForever(ctx, time.Millisecond); err != nil {
		t.Fatalf("RunForever terminated on invalid outcome: %v", err)
	}
	failed := server.sent("FLOW.FAIL")
	if len(failed) != 1 || asString(failed[0][1]) != "bad-fifo" ||
		!strings.Contains(asString(failed[0][indexOf(failed[0], "ERROR")+1]), "priority is not supported for fifo state") {
		t.Fatalf("FLOW.FAIL calls = %v, want bad-fifo with FIFO reason", failed)
	}
	completed := server.sent("FLOW.COMPLETE")
	if len(completed) != 1 || asString(completed[0][1]) != "good-order" {
		t.Fatalf("FLOW.COMPLETE calls = %v, want good-order", completed)
	}
}
