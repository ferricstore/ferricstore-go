package ferricstore

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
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

func TestAuditTransitionManyNativeOmitsEmptyLeaseToken(t *testing.T) {
	exec := &fakeExecutor{value: []byte("OK")}
	client := NewClientWithExecutor(exec)

	_, err := client.TransitionMany(context.Background(), TransitionManyOptions{
		PartitionKey: "tenant-1",
		FromState:    "queued",
		ToState:      "ready",
		Items: []FencedItem{
			{ID: "waiting-1", FencingToken: 1},
			{ID: "held-1", FencingToken: 2, LeaseToken: "lease-1"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	command, err := buildNativeCommand(exec.calls[0])
	if err != nil {
		t.Fatal(err)
	}
	if command.opcode != nativeOpFlowTransitionMany {
		t.Fatalf("opcode = %#x, want %#x", command.opcode, nativeOpFlowTransitionMany)
	}
	items := command.payload.(map[string]any)["items"].([]any)
	first := items[0].(map[string]any)
	if _, exists := first["lease_token"]; exists {
		t.Fatalf("waiting item unexpectedly included lease_token: %#v", first)
	}
	second := items[1].(map[string]any)
	if got := second["lease_token"]; got != "lease-1" {
		t.Fatalf("held item lease_token = %#v, want %q", got, "lease-1")
	}

	// Verify MIXED partition mode too.
	_, err = client.TransitionMany(context.Background(), TransitionManyOptions{
		FromState: "queued",
		ToState:   "ready",
		Items: []FencedItem{
			{ID: "waiting-2", PartitionKey: "p1", FencingToken: 3},
			{ID: "held-2", PartitionKey: "p2", FencingToken: 4, LeaseToken: "lease-2"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	mixedCommand, err := buildNativeCommand(exec.calls[1])
	if err != nil {
		t.Fatal(err)
	}
	mixedItems := mixedCommand.payload.(map[string]any)["items"].([]any)
	if _, exists := mixedItems[0].(map[string]any)["lease_token"]; exists {
		t.Fatalf("mixed waiting item unexpectedly included lease_token: %#v", mixedItems[0])
	}
	if got := mixedItems[1].(map[string]any)["lease_token"]; got != "lease-2" {
		t.Fatalf("mixed held item lease_token = %#v, want %q", got, "lease-2")
	}

	// Direct native builder with empty string also omits lease_token.
	direct, err := buildNativeCommand([]any{
		"FLOW.TRANSITION_MANY", "tenant-1", "queued", "ready", "ITEMS", "f1", int64(1), "",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := direct.payload.(map[string]any)["items"].([]any)[0].(map[string]any)["lease_token"]; exists {
		t.Fatalf("direct empty lease_token should be omitted: %#v", direct.payload)
	}

	// HTTP array form keeps "-" so server text parser clears lease_token.
	encoded, err := encodeHTTPCommandWithState(exec.calls[0], newHTTPEncodeState(nativeMaxContainerItems))
	if err != nil {
		t.Fatal(err)
	}
	arr, ok := encoded.([]any)
	if !ok {
		t.Fatalf("HTTP TransitionMany encoded as %T, want array", encoded)
	}
	itemsPos := indexOf(arr, "ITEMS")
	if itemsPos < 0 || arr[itemsPos+3] != "-" || arr[itemsPos+6] != "lease-1" {
		t.Fatalf("HTTP TransitionMany items = %#v", arr)
	}
}

func TestAuditSetPolicyNativeAndHTTPWithMaxRunningRetentionAndMaxReleases(t *testing.T) {
	maxReleases := int64(5)
	expectedGen := int64(2)
	opt := PolicyOptions{
		MaxReleases:        &maxReleases,
		ExpectedGeneration: &expectedGen,
		RetentionTTLMS:     60_000,
		HistoryMaxEvents:   500,
		StatePolicies: map[string]FlowStatePolicy{
			"charge": {
				Mode:             FlowStateModeFIFO,
				MaxRunning:       4,
				RetentionTTLMS:   30_000,
				HistoryMaxEvents: 100,
			},
		},
	}
	serverReply := map[string]any{
		"type":         "order",
		"generation":   int64(3),
		"max_releases": int64(5),
		"retention":    map[string]any{"ttl_ms": int64(60_000), "history_max_events": int64(500)},
		"states": map[string]any{
			"charge": map[string]any{
				"mode":       "fifo",
				"retention":  map[string]any{"ttl_ms": int64(30_000), "history_max_events": int64(100)},
				"governance": map[string]any{"limits": map[string]any{"running": map[string]any{"limit": int64(4)}}},
			},
		},
	}

	// Native encoding check.
	exec := &fakeExecutor{value: serverReply}
	if _, err := NewClientWithExecutor(exec).SetPolicy(context.Background(), "order", opt); err != nil {
		t.Fatalf("SetPolicy native failed: %v", err)
	}
	command, err := buildNativeCommand(exec.calls[0])
	if err != nil {
		t.Fatal(err)
	}
	if command.opcode != nativeOpFlowPolicySet {
		t.Fatalf("native opcode = %#x, want %#x (FLOW.POLICY.SET)", command.opcode, nativeOpFlowPolicySet)
	}
	if command.replayPolicy != nativeReplayNever {
		t.Fatalf("replayPolicy = %v, want nativeReplayNever for CAS SetPolicy", command.replayPolicy)
	}
	payload := command.payload.(map[string]any)
	if payload["max_releases"] != int64(5) {
		t.Fatalf("payload max_releases = %#v, want 5", payload["max_releases"])
	}
	wantRetention := map[string]any{"ttl_ms": int64(60_000), "history_max_events": int64(500)}
	if !reflect.DeepEqual(payload["retention"], wantRetention) {
		t.Fatalf("payload retention = %#v, want %#v", payload["retention"], wantRetention)
	}
	charge := payload["states"].(map[string]any)["charge"].(map[string]any)
	wantGov := map[string]any{"limits": map[string]any{"running": map[string]any{"limit": int64(4)}}}
	if !reflect.DeepEqual(charge["governance"], wantGov) {
		t.Fatalf("state governance = %#v, want %#v", charge["governance"], wantGov)
	}

	// HTTP end-to-end check.
	var receivedCommand map[string]any
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read HTTP body: %v", err)
			return
		}
		var req struct {
			Commands []json.RawMessage `json:"commands"`
		}
		if err := json.Unmarshal(body, &req); err != nil || len(req.Commands) != 1 {
			t.Errorf("unexpected HTTP request: %s (%v)", body, err)
			return
		}
		if err := json.Unmarshal(req.Commands[0], &receivedCommand); err != nil {
			t.Errorf("HTTP FLOW.POLICY.SET must be structured object, got %s", req.Commands[0])
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		resp, _ := json.Marshal(map[string]any{
			"encoding": httpBinaryEncoding,
			"results":  []any{map[string]any{"status": "ok", "value": serverReply}},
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
		t.Fatalf("SetPolicy HTTP failed: %v", err)
	}
	if receivedCommand["command"] != "FLOW.POLICY.SET" || int(receivedCommand["opcode"].(float64)) != nativeOpFlowPolicySet {
		t.Fatalf("HTTP command descriptor = %#v", receivedCommand)
	}
	decodedHTTPPayload, err := decodeHTTPValue(receivedCommand["payload"])
	if err != nil {
		t.Fatal(err)
	}
	httpPayload := decodedHTTPPayload.(map[string]any)
	if asInt64(httpPayload["max_releases"]) != 5 {
		t.Fatalf("HTTP payload max_releases = %#v, want 5", httpPayload["max_releases"])
	}
	httpRetention := httpPayload["retention"].(map[string]any)
	if asInt64(httpRetention["ttl_ms"]) != 60_000 || asInt64(httpRetention["history_max_events"]) != 500 {
		t.Fatalf("HTTP payload retention = %#v", httpRetention)
	}
	httpCharge := httpPayload["states"].(map[string]any)["charge"].(map[string]any)
	if asInt64(nativeErrorField(nativeErrorField(nativeErrorField(httpCharge["governance"], "limits"), "running"), "limit")) != 4 {
		t.Fatalf("HTTP payload state governance = %#v", httpCharge["governance"])
	}
}

func TestAuditWaitingLanesPipelineExplicitLaneReconnectAndBudget(t *testing.T) {
	// 1. Pipeline with a blocking command must use the SAME waiting lane for
	// outer PIPELINE frame and inner command descriptors, without double allocation.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()

	type seenPipeline struct {
		outerLane uint32
		innerLane int64
	}
	seenCh := make(chan seenPipeline, 4)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				reader, writer := bufio.NewReader(c), bufio.NewWriter(c)
				startup, err := readNativeRequestFrame(reader)
				if err != nil {
					return
				}
				if writeNativeTestResponse(writer, startup, nativeStatusOK, map[string]any{
					"multiplexing": map[string]any{"max_lanes_per_connection": int64(1024)},
				}) != nil {
					return
				}
				for {
					frame, err := readNativeRequestFrame(reader)
					if err != nil {
						return
					}
					decoded, _, err := decodeNativeValue(frame.body)
					if err != nil {
						return
					}
					if frame.opcode == nativeOpPipeline {
						cmds := decoded.(map[string]any)["commands"].([]any)
						innerLane := asInt64(cmds[0].(map[string]any)["lane_id"])
						seenCh <- seenPipeline{outerLane: frame.laneID, innerLane: innerLane}
						_ = writeNativeTestResponse(writer, frame, nativeStatusOK, []any{[]any{"ok", []any{}}})
						continue
					}
					_ = writeNativeTestResponse(writer, frame, nativeStatusOK, []any{})
				}
			}(conn)
		}
	}()

	exec := NewNativeExecutor(listener.Addr().String(), WithNativeTimeout(2*time.Second), WithNativeHeartbeat(0, 0))
	defer func() { _ = exec.Close() }()

	blockingCmd := [][]any{{"FLOW.CLAIM_DUE", "email", "WORKER", "w", "BLOCK", int64(500)}}
	if _, err := exec.Pipeline(context.Background(), blockingCmd); err != nil {
		t.Fatal(err)
	}
	seen := <-seenCh
	if seen.outerLane < nativeFirstWaitingLane {
		t.Fatalf("pipeline outer lane = %d, want >= %d", seen.outerLane, nativeFirstWaitingLane)
	}
	if seen.innerLane != int64(seen.outerLane) {
		t.Fatalf("pipeline lane mismatch: outer=%d inner=%d", seen.outerLane, seen.innerLane)
	}
	exec.mu.Lock()
	used, freeCount := exec.waitingLanes.used, len(exec.waitingLanes.free)
	exec.mu.Unlock()
	if used != 1 || freeCount != 1 {
		t.Fatalf("waitingLanes after 1 pipeline: used=%d free=%d, want used=1 free=1", used, freeCount)
	}

	// 2. Explicit caller-pinned lane is preserved on pipelineDetailedOnLane and waitingLane.
	if _, err := exec.pipelineDetailedOnLane(context.Background(), blockingCmd, 7); err != nil {
		t.Fatal(err)
	}
	pinned := <-seenCh
	if pinned.outerLane != 7 || pinned.innerLane != 7 {
		t.Fatalf("pinned pipeline lanes: outer=%d inner=%d, want 7/7", pinned.outerLane, pinned.innerLane)
	}
	if lane, giveBack := exec.waitingLane(7, nativeRequestBudget{extension: time.Second}); lane != 7 || giveBack != nil {
		t.Fatalf("waitingLane(7) = (%d, non-nil=%v), want (7, false)", lane, giveBack != nil)
	}

	// 3. Reconnect resets waitingLanes and ignores stale giveBack from old connection.
	reconn := NewNativeExecutor("127.0.0.1:1")
	reconn.mu.Lock()
	reconn.limitWaitingLanesLocked(1024)
	reconn.mu.Unlock()
	waits := nativeRequestBudget{extension: time.Second}
	oldLanes := make([]func(), 5)
	for i := range oldLanes {
		_, oldLanes[i] = reconn.waitingLane(nativeAutoLaneID, waits)
	}
	// Simulate disconnect + reconnect to smaller server (max_lanes = 4 => 2 waiting lanes).
	reconn.mu.Lock()
	_ = reconn.closeConnLocked()
	reconn.applyHelloContractLocked(nativeHelloContract{advertisedLanes: 4, maxDataLanes: 4})
	reconn.mu.Unlock()
	// Stale giveBacks from previous connection fire late.
	for _, gb := range oldLanes {
		gb()
	}
	l1, _ := reconn.waitingLane(nativeAutoLaneID, waits)
	l2, _ := reconn.waitingLane(nativeAutoLaneID, waits)
	l3, gb3 := reconn.waitingLane(nativeAutoLaneID, waits)
	if l1 != nativeFirstWaitingLane || l2 != nativeFirstWaitingLane+1 {
		t.Fatalf("post-reconnect lanes = %d, %d; want %d, %d", l1, l2, nativeFirstWaitingLane, nativeFirstWaitingLane+1)
	}
	if l3 != nativeAutoLaneID || gb3 != nil {
		t.Fatalf("third waiting lane on 4-lane server = (%d, non-nil=%v), want fallback to nativeAutoLaneID", l3, gb3 != nil)
	}

	// 4. maxDataLanes + waitingLanes.allowed <= serverLanes, keeping maxDataLanes >= 1.
	for _, tc := range []struct {
		serverLanes   uint32
		protocolLanes uint32
	}{
		{serverLanes: 1, protocolLanes: 8},
		{serverLanes: 2, protocolLanes: 8},
		{serverLanes: 3, protocolLanes: 8},
		{serverLanes: 4, protocolLanes: 8},
		{serverLanes: 8, protocolLanes: 8},
		{serverLanes: 16, protocolLanes: 16},
		{serverLanes: 1024, protocolLanes: 8},
		{serverLanes: 1024, protocolLanes: 800},
	} {
		e := NewNativeExecutor("127.0.0.1:1", WithNativeLanes(tc.protocolLanes))
		e.mu.Lock()
		e.applyHelloContractLocked(nativeHelloContract{
			advertisedLanes: tc.serverLanes,
			maxDataLanes:    tc.serverLanes,
		})
		dataLanes := e.maxDataLanes
		var waitingAllowed uint32
		if e.waitingLanes.allowed != nil {
			waitingAllowed = *e.waitingLanes.allowed
		}
		e.mu.Unlock()
		if dataLanes < 1 {
			t.Fatalf("serverLanes=%d protocolLanes=%d: maxDataLanes=%d, want >= 1", tc.serverLanes, tc.protocolLanes, dataLanes)
		}
		if dataLanes+waitingAllowed > tc.serverLanes {
			t.Fatalf("serverLanes=%d protocolLanes=%d: dataLanes(%d) + waiting(%d) > serverLanes",
				tc.serverLanes, tc.protocolLanes, dataLanes, waitingAllowed)
		}
	}
}

func TestAuditBlockZeroOnClaimDueAndScheduleFireDueWaitsIndefinitely(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []any
	}{
		{"claim due BLOCK 0", []any{"FLOW.CLAIM_DUE", "job", "BLOCK", int64(0)}},
		{"claim due BLOCK_MS 0", []any{"FLOW.CLAIM_DUE", "job", "BLOCK_MS", int64(0)}},
		{"schedule fire due BLOCK 0", []any{"FLOW.SCHEDULE.FIRE_DUE", "BLOCK", int64(0)}},
		{"schedule fire due BLOCK_MS 0", []any{"FLOW.SCHEDULE.FIRE_DUE", "BLOCK_MS", int64(0)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			budget := blockingCommandBudget(tc.args)
			if !budget.disableDefault || !budget.waits() {
				t.Fatalf("blockingCommandBudget(%v) = %#v, want disableDefault=true", tc.args, budget)
			}
		})
	}
	if budget := blockingCommandBudget([]any{"FLOW.CLAIM_DUE", "job", "BLOCK_MS", int64(250)}); budget.extension != 250*time.Millisecond {
		t.Fatalf("BLOCK_MS 250 budget = %#v, want 250ms", budget)
	}
	if budget := nativeBlockingMillisecondsBudget(0); !budget.disableDefault || !budget.waits() {
		t.Fatalf("nativeBlockingMillisecondsBudget(0) = %#v, want disableDefault=true", budget)
	}
	if budget := nativeBlockingMillisecondsBudget(-1); budget.waits() {
		t.Fatalf("nativeBlockingMillisecondsBudget(-1) = %#v, want non-waiting", budget)
	}
	if claim := (WorkerOptions{}).claim("email", "w"); claim.BlockMS != nil {
		t.Fatalf("worker default claim set BlockMS=%v, want nil", *claim.BlockMS)
	}
}

type delayedExtendExecutor struct {
	flowServer
	delay       time.Duration
	started     chan struct{}
	onceStarted sync.Once
	inFlight    atomic.Int32
	canceled    atomic.Bool
}

func (e *delayedExtendExecutor) Do(ctx context.Context, args ...any) (any, error) {
	if commandName(args) == "FLOW.EXTEND_LEASE" {
		e.inFlight.Add(1)
		defer e.inFlight.Add(-1)
		e.onceStarted.Do(func() { close(e.started) })
		timer := time.NewTimer(e.delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			e.canceled.Store(true)
			return nil, ctx.Err()
		case <-timer.C:
			return []byte("OK"), nil
		}
	}
	return e.flowServer.Do(ctx, args...)
}

func TestAuditLeaseRenewalWaitsWithoutCancelingInFlightRPCs(t *testing.T) {
	t.Run("RunOnce waits cleanly without canceling ExtendLease", func(t *testing.T) {
		exec := &delayedExtendExecutor{
			flowServer: flowServer{waiting: []string{"a"}},
			delay:      15 * time.Millisecond,
			started:    make(chan struct{}),
		}
		worker := NewQueueClient(NewClientWithExecutor(exec)).Queue("email").Worker("w", func(_ context.Context, _ FlowRecord) error {
			<-exec.started
			return nil
		}, WorkerOptions{LeaseMS: 60})
		result, err := worker.RunOnce(context.Background())
		if err != nil || result.Completed != 1 {
			t.Fatalf("result = %+v, %v", result, err)
		}
		if got := exec.inFlight.Load(); got != 0 {
			t.Fatalf("in-flight ExtendLease after RunOnce = %d, want 0", got)
		}
		if exec.canceled.Load() {
			t.Fatal("stop() canceled in-flight ExtendLease context; must not tear down shared connection")
		}
	})

	t.Run("Drain waits cleanly without canceling ExtendLease", func(t *testing.T) {
		exec := &delayedExtendExecutor{
			flowServer: flowServer{waiting: []string{"a"}},
			delay:      15 * time.Millisecond,
			started:    make(chan struct{}),
		}
		worker := NewQueueClient(NewClientWithExecutor(exec)).Queue("email").Worker("w", func(ctx context.Context, _ FlowRecord) error {
			<-ctx.Done()
			return ctx.Err()
		}, WorkerOptions{LeaseMS: 60})
		handle := worker.Start(context.Background(), time.Millisecond)
		<-exec.started
		if _, err := handle.Drain(DrainOptions{Timeout: 5 * time.Millisecond}); err != nil {
			t.Fatal(err)
		}
		if got := exec.inFlight.Load(); got != 0 {
			t.Fatalf("in-flight ExtendLease after Drain = %d, want 0", got)
		}
		if exec.canceled.Load() {
			t.Fatal("Drain canceled in-flight ExtendLease context; must not tear down shared connection")
		}
	})

	t.Run("closed done spawns zero extensions", func(t *testing.T) {
		var calls atomic.Int32
		batch := &heldBatch{
			leaseMS: 100,
			extend: func(context.Context, ClaimedItem) error {
				calls.Add(1)
				return nil
			},
		}
		records := make([]FlowRecord, 32)
		for i := range records {
			records[i] = FlowRecord{ID: "job", LeaseToken: "lease", FencingToken: 1}
		}
		batch.hold(records)
		done := make(chan struct{})
		close(done)
		batch.extendLeases(context.Background(), 100*time.Millisecond, done)
		if got := calls.Load(); got != 0 {
			t.Fatalf("extendLeases started %d calls after done closed, want 0", got)
		}
	})
}

func TestAuditWorkflowSettleDoesNotFailFlowOnPreSendAuthBackpressureClosedOrBugs(t *testing.T) {
	preSendNonCodecErrors := []struct {
		name string
		err  error
	}{
		{"auth WRONGPASS", markCommandNotSent(NativeError{Status: nativeStatusAuth, Value: "WRONGPASS"})},
		{"no inflight credit", markCommandNotSent(errNativeNoInflightCredit)},
		{"server lane queue closed", markCommandNotSent(errNativeServerLaneQueueClosed)},
		{"transaction connection lost", markCommandNotSent(errTransactionConnectionLost)},
		{"HTTP closed", markCommandNotSent(&HTTPError{Code: "closed", Message: "FerricStore HTTP executor is closed"})},
	}

	for _, tc := range preSendNonCodecErrors {
		t.Run(tc.name, func(t *testing.T) {
			server := &flowServer{waiting: []string{"a"}}
			server.answer = func(args []any) (any, error, bool) {
				if commandName(args) == "FLOW.COMPLETE" {
					return nil, tc.err, true
				}
				return nil, nil, false
			}
			wf := NewWorkflowClient(NewClientWithExecutor(server, WithCodec(JSONCodec{}))).Workflow("email", "queued")
			wf.State("queued", func(context.Context, WorkflowContext) (Outcome, error) {
				return CompleteWith("ok"), nil
			})
			_, err := wf.Worker("w", nil, WorkerOptions{}).RunOnce(context.Background())
			if err == nil || !errors.Is(err, tc.err) {
				t.Fatalf("RunOnce err = %v, want %v", err, tc.err)
			}
			if failed := server.sent("FLOW.FAIL"); len(failed) != 0 {
				t.Fatalf("pre-send error %q permanently failed Flow: %v", tc.name, failed)
			}
		})
	}

	t.Run("invalid outcomes fail only that Flow and keep worker running", func(t *testing.T) {
		server := &flowServer{waiting: []string{"bad-nil", "bad-state", "good"}}
		wf := NewWorkflowClient(NewClientWithExecutor(server)).Workflow("email", "queued")
		wf.State("queued", func(_ context.Context, w WorkflowContext) (Outcome, error) {
			switch w.ID() {
			case "bad-nil":
				return nil, nil
			case "bad-state":
				return TransitionResult{ToState: "running"}, nil
			default:
				return CompleteWith("ok"), nil
			}
		})
		result, err := wf.Worker("w", nil, WorkerOptions{}).RunOnce(context.Background())
		if err != nil || result.Applied != 3 {
			t.Fatalf("result = %+v, err = %v; want err=nil, Applied=3", result, err)
		}
		failed := server.sent("FLOW.FAIL")
		if len(failed) != 2 {
			t.Fatalf("FLOW.FAIL calls = %v, want 2", failed)
		}
		if completed := server.sent("FLOW.COMPLETE"); len(completed) != 1 || completed[0][1] != "good" {
			t.Fatalf("FLOW.COMPLETE calls = %v, want [good]", completed)
		}
	})

	t.Run("withStorableError does not retry on closed or auth error", func(t *testing.T) {
		attempts := 0
		want := markCommandNotSent(NativeError{Status: nativeStatusAuth, Value: "WRONGPASS"})
		err := withStorableError(context.Background(), errors.New("boom"), func(_ context.Context, _ any) error {
			attempts++
			return want
		})
		if !errors.Is(err, want) || attempts != 1 {
			t.Fatalf("attempts=%d err=%v, want 1 attempt with %v", attempts, err, want)
		}
	})

	t.Run("genuine deferred codec error still fails Flow cleanly", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = listener.Close() }()

		var failMu sync.Mutex
		var failErrors []string
		go func() {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			reader, writer := bufio.NewReader(conn), bufio.NewWriter(conn)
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
					_ = writeNativeTestResponse(writer, frame, nativeStatusOK, []any{map[string]any{
						"id": "a", "type": "email", "state": "running", "run_state": "queued",
						"partition_key": "p", "lease_token": "l1", "fencing_token": int64(1),
					}})
				case nativeOpFlowFail:
					decoded, _, _ := decodeNativeValue(frame.body)
					failMu.Lock()
					failErrors = append(failErrors, asString(decoded.(map[string]any)["error"]))
					failMu.Unlock()
					_ = writeNativeTestResponse(writer, frame, nativeStatusOK, []byte("OK"))
				default:
					_ = writeNativeTestResponse(writer, frame, nativeStatusOK, []byte("OK"))
				}
			}
		}()

		exec := NewNativeExecutor(listener.Addr().String(), WithNativeTimeout(2*time.Second), WithNativeHeartbeat(0, 0))
		defer func() { _ = exec.Close() }()
		wf := NewWorkflowClient(NewClientWithExecutor(exec, WithCodec(JSONCodec{}))).Workflow("email", "queued")
		wf.State("queued", func(context.Context, WorkflowContext) (Outcome, error) {
			return CompleteWith(func() {}), nil
		})
		result, err := wf.Worker("w", nil, WorkerOptions{}).RunOnce(context.Background())
		if err != nil || result.Applied != 1 {
			t.Fatalf("result = %+v, err = %v", result, err)
		}
		failMu.Lock()
		defer failMu.Unlock()
		if len(failErrors) != 1 || !strings.Contains(failErrors[0], "cannot be stored") {
			t.Fatalf("FLOW.FAIL errors = %v", failErrors)
		}
	})
}

func TestAuditMediumRegressions(t *testing.T) {
	t.Run("recordsOrNil rejects malformed non-error items in partial refusal batch", func(t *testing.T) {
		for _, bad := range []any{int64(42), "garbage", nil, []any{"OK"}, map[string]any{"state": "done"}} {
			reply := []any{bad, []any{"error", "ERR stale flow lease"}}
			_, err := recordsOrNil(reply, RawCodec{}, 2)
			var refusals flowBatchRefusals
			if err == nil || errors.As(err, &refusals) {
				t.Fatalf("recordsOrNil(%#v) = %v; want malformed-item error, not partial refusal", bad, err)
			}
		}
		// Valid OK or valid FlowRecord alongside error still returns flowBatchRefusals.
		for _, good := range []any{"OK", []byte("OK"), map[string]any{"id": "a", "state": "completed"}} {
			reply := []any{good, []any{"error", "ERR stale flow lease"}}
			_, err := recordsOrNil(reply, RawCodec{}, 2)
			var refusals flowBatchRefusals
			if !errors.As(err, &refusals) || refusals[1] != "ERR stale flow lease" {
				t.Fatalf("recordsOrNil(%#v) = %v; want flowBatchRefusals", good, err)
			}
		}
	})

	t.Run("native map duplicate keys rejected on OK frames and tolerated on error frames", func(t *testing.T) {
		raw := []byte{6}
		raw = appendUint32(raw, 2)
		raw = appendNativeMapEntryForTest(raw, "code", 1)
		raw = appendNativeMapEntryForTest(raw, "code", 2)

		if _, _, err := decodeNativeValue(raw); err == nil || !strings.Contains(err.Error(), "duplicate") {
			t.Fatalf("decodeNativeValue duplicate key err = %v, want duplicate rejection", err)
		}
		frame := nativeFrame{laneID: 1, opcode: nativeOpGet, requestID: 1}
		okBody := append([]byte{0, byte(nativeStatusOK)}, raw...)
		if _, err := decodeNativeResponseFrame(frame, okBody, 0); err == nil || !strings.Contains(err.Error(), "duplicate") {
			t.Fatalf("STATUS_OK duplicate key err = %v, want duplicate rejection", err)
		}
		errBody := append([]byte{0, byte(nativeStatusError)}, raw...)
		resp, err := decodeNativeResponseFrame(frame, errBody, 0)
		if err != nil {
			t.Fatalf("error frame duplicate key failed: %v", err)
		}
		if got := asInt64(nativeErrorField(resp.value, "code")); got != 1 {
			t.Fatalf("error frame kept %d, want first key value 1", got)
		}
	})

	t.Run("GovernanceError conflict, message forms, and HTTPError Code fallback", func(t *testing.T) {
		// GOVERNANCE_CONFLICT on NativeError.
		var refused *GovernanceError
		nativeConflict := NativeError{Status: nativeStatusError, Value: map[string]any{
			"code": "GOVERNANCE_CONFLICT", "message": "approval already decided",
		}}
		if !errors.As(nativeConflict, &refused) || refused.Reason != GovernanceConflict {
			t.Fatalf("GOVERNANCE_CONFLICT native = %#v", refused)
		}

		// Message-based limit exhaustion variants.
		for _, msg := range []string{
			"Governance limit exceeded",
			"ERR Governance limit exceeded",
			"ERR Governance credits exhausted for flow-running:mail/queued",
		} {
			var g *GovernanceError
			if !errors.As(NativeError{Status: nativeStatusError, Value: msg}, &g) || g.Reason != GovernanceLimitExhausted {
				t.Fatalf("message %q did not match GovernanceLimitExhausted (%#v)", msg, g)
			}
		}

		// HTTPError fallback to e.Code when e.Details["code"] is missing.
		for _, tc := range []struct {
			code string
			want GovernanceReason
		}{
			{"GOVERNANCE_LIMIT_EXCEEDED", GovernanceLimitExhausted},
			{"GOVERNANCE_CONFLICT", GovernanceConflict},
		} {
			httpErr := &HTTPError{Code: tc.code, Message: "refused", RetryAfterMS: 250}
			var g *GovernanceError
			if !errors.As(httpErr, &g) || g.Reason != tc.want || g.RetryAfter != 250*time.Millisecond {
				t.Fatalf("HTTPError(%s) = %#v, want reason=%s retryAfter=250ms", tc.code, g, tc.want)
			}
		}
	})

	t.Run("GetWithPayload and hydrateOmittedPayloads clear PayloadOmitted, recompute FailureReason, and guard leftOut", func(t *testing.T) {
		payload := []byte(`{"sku":"book"}`)
		errPayload := []byte(`{"reason":"card_declined","detail":"expired"}`)
		exec := &fakeExecutor{values: []any{
			map[string]any{
				"id": "f1", "type": "order", "state": "failed",
				"payload_omitted": true, "payload_ref": "ref:p", "payload_size": int64(70_000),
				"error_omitted": true, "error_ref": "ref:e", "error_size": int64(80_000),
			},
			[]any{payload, errPayload},
		}}
		client := NewClientWithExecutor(exec, WithCodec(JSONCodec{}))
		record, err := client.GetWithPayload(context.Background(), "f1", "p", nil)
		if err != nil {
			t.Fatal(err)
		}
		if record.PayloadOmitted {
			t.Fatal("GetWithPayload did not clear PayloadOmitted after hydrating payload")
		}
		if record.FailureReason != "card_declined" {
			t.Fatalf("FailureReason = %q, want %q", record.FailureReason, "card_declined")
		}

		// leftOut omission map must NOT be stored as payload/result/error.
		omission := map[string]any{"value_omitted": true, "value_size": int64(200_000)}
		leftOutExec := &fakeExecutor{values: []any{
			map[string]any{
				"id": "f2", "type": "order", "state": "completed",
				"payload_omitted": true, "payload_ref": "ref:p", "payload_size": int64(70_000),
				"result_omitted": true, "result_ref": "ref:r", "result_size": int64(70_000),
			},
			[]any{omission, omission},
		}}
		leftOutRecord, err := NewClientWithExecutor(leftOutExec, WithCodec(JSONCodec{})).GetWithPayload(context.Background(), "f2", "p", nil)
		if err != nil {
			t.Fatal(err)
		}
		if leftOutRecord.Payload != nil || leftOutRecord.Result != nil || !leftOutRecord.PayloadOmitted {
			t.Fatalf("GetWithPayload stored omission map: payload=%#v result=%#v omitted=%v",
				leftOutRecord.Payload, leftOutRecord.Result, leftOutRecord.PayloadOmitted)
		}

		// hydrateOmittedPayloads clears PayloadOmitted on success and guards leftOut.
		records := []FlowRecord{
			{ID: "h1", PayloadOmitted: true, PayloadRef: "ref:h1", PayloadSize: 70_000},
			{ID: "h2", PayloadOmitted: true, PayloadRef: "ref:h2", PayloadSize: 70_000},
		}
		hydrateExec := &fakeExecutor{values: []any{[]any{payload, omission}}}
		if err := NewClientWithExecutor(hydrateExec, WithCodec(JSONCodec{})).hydrateOmittedPayloads(context.Background(), records, nil, nil); err != nil {
			t.Fatal(err)
		}
		if records[0].PayloadOmitted || records[0].Payload == nil {
			t.Fatalf("hydrated record[0] = payload:%#v omitted:%v", records[0].Payload, records[0].PayloadOmitted)
		}
		if !records[1].PayloadOmitted || records[1].Payload != nil {
			t.Fatalf("leftOut record[1] = payload:%#v omitted:%v", records[1].Payload, records[1].PayloadOmitted)
		}
	})
}
