package ferricstore

import (
	"bufio"
	"context"
	"errors"
	"fmt"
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

func TestWorkerHeartbeatValidationAndWireFormat(t *testing.T) {
	ctx := context.Background()
	long257 := strings.Repeat("a", 257)
	tooMany := make([]string, 1025)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("p-%d", i)
	}

	// Invalid WorkerHeartbeat options.
	for name, opt := range map[string]WorkerHeartbeatOptions{
		"empty pool":       {Pool: "", Worker: "w", PartitionKeys: []string{"p"}},
		"pool > 256B":      {Pool: long257, Worker: "w", PartitionKeys: []string{"p"}},
		"empty worker":     {Pool: "pool", Worker: "", PartitionKeys: []string{"p"}},
		"worker > 256B":    {Pool: "pool", Worker: long257, PartitionKeys: []string{"p"}},
		"empty partitions": {Pool: "pool", Worker: "w", PartitionKeys: nil},
		"1025 partitions":  {Pool: "pool", Worker: "w", PartitionKeys: tooMany},
		"empty key entry":  {Pool: "pool", Worker: "w", PartitionKeys: []string{"p", ""}},
		"key entry > 256B": {Pool: "pool", Worker: "w", PartitionKeys: []string{long257}},
		"ttl too low":      {Pool: "pool", Worker: "w", PartitionKeys: []string{"p"}, TTLMS: 999},
		"ttl too high":     {Pool: "pool", Worker: "w", PartitionKeys: []string{"p"}, TTLMS: 600_001},
		"ttl negative":     {Pool: "pool", Worker: "w", PartitionKeys: []string{"p"}, TTLMS: -1},
	} {
		t.Run(name, func(t *testing.T) {
			exec := &fakeExecutor{}
			if _, err := NewClientWithExecutor(exec).WorkerHeartbeat(ctx, opt); err == nil {
				t.Fatalf("expected validation error for %s", name)
			}
			if len(exec.calls) != 0 {
				t.Fatalf("invalid heartbeat reached transport: %#v", exec.calls)
			}
		})
	}

	// Invalid WorkerLeave / ListWorkers.
	client := NewClientWithExecutor(&fakeExecutor{})
	if err := client.WorkerLeave(ctx, "", "w"); err == nil {
		t.Fatal("WorkerLeave accepted empty pool")
	}
	if err := client.WorkerLeave(ctx, "p", long257); err == nil {
		t.Fatal("WorkerLeave accepted 257B worker")
	}
	if _, err := client.ListWorkers(ctx, "", ListWorkersOptions{}); err == nil {
		t.Fatal("ListWorkers accepted empty pool")
	}
	if _, err := client.ListWorkers(ctx, "p", ListWorkersOptions{Limit: 1001}); err == nil {
		t.Fatal("ListWorkers accepted Limit=1001")
	}
	if _, err := client.ListWorkers(ctx, "p", ListWorkersOptions{Limit: -1}); err == nil {
		t.Fatal("ListWorkers accepted Limit=-1")
	}

	// Native opcodes, payloads, capabilities, and leader routing.
	hbCmd, err := buildNativeCommand([]any{"FLOW.WORKER_HEARTBEAT", "render", "gpu-1", "TTL", int64(15000), "PARTITIONS", 2, "a", "b"})
	if err != nil {
		t.Fatal(err)
	}
	if hbCmd.opcode != 0x0263 || hbCmd.requiredCap != nativeCapWorkerHeartbeat {
		t.Fatalf("heartbeat cmd = %#x cap=%v", hbCmd.opcode, hbCmd.requiredCap)
	}
	hbPayload := hbCmd.payload.(map[string]any)
	if hbPayload["pool"] != "render" || hbPayload["worker"] != "gpu-1" || hbPayload["ttl_ms"] != int64(15000) ||
		!reflect.DeepEqual(hbPayload["partition_keys"], []string{"a", "b"}) {
		t.Fatalf("heartbeat payload = %#v", hbPayload)
	}

	leaveCmd, err := buildNativeCommand([]any{"FLOW.WORKER_LEAVE", "render", "gpu-1"})
	if err != nil || leaveCmd.opcode != 0x0264 || leaveCmd.requiredCap != nativeCapWorkerHeartbeat {
		t.Fatalf("leave cmd = (%+v, %v)", leaveCmd, err)
	}

	listCmd, err := buildNativeCommand([]any{"FLOW.WORKERS", "render", "LIMIT", int64(50)})
	if err != nil || listCmd.opcode != 0x0265 || listCmd.requiredCap != nativeCapWorkerHeartbeat {
		t.Fatalf("list cmd = (%+v, %v)", listCmd, err)
	}
	if listCmd.payload.(map[string]any)["limit"] != int64(50) {
		t.Fatalf("list payload = %#v", listCmd.payload)
	}

	// Leader routing in cluster router.
	for _, args := range [][]any{
		{"FLOW.WORKER_HEARTBEAT", "render", "gpu-1", "PARTITIONS", 2, "a", "b"},
		{"FLOW.WORKER_LEAVE", "render", "gpu-1"},
		{"FLOW.WORKERS", "render"},
	} {
		key, ok := routingKeyForCommand(args)
		if !ok || key != topologyRouteSlot(0) {
			t.Fatalf("%v routed to (%#v, %v), want topologyRouteSlot(0)", args[0], key, ok)
		}
	}
}

func TestWorkerHeartbeatCapabilityGateAndHTTPMapping(t *testing.T) {
	done := make(chan struct{})
	server := startScriptedNativeServer(t, v0218Hello(nil, map[string]bool{"worker_heartbeat": false}),
		func(reader *bufio.Reader, _ *bufio.Writer, conn net.Conn) error {
			<-done
			return expectNoFurtherFrames(reader, conn, 100*time.Millisecond)
		})
	client := newScriptedClient(t, server.addr)
	ctx := context.Background()

	if _, err := client.WorkerHeartbeat(ctx, WorkerHeartbeatOptions{Pool: "p", Worker: "w", PartitionKeys: []string{"k"}}); !errors.Is(err, ErrWorkerHeartbeatUnsupported) {
		t.Fatalf("WorkerHeartbeat = %v, want ErrWorkerHeartbeatUnsupported", err)
	}
	if err := client.WorkerLeave(ctx, "p", "w"); !errors.Is(err, ErrWorkerHeartbeatUnsupported) {
		t.Fatalf("WorkerLeave = %v, want ErrWorkerHeartbeatUnsupported", err)
	}
	if _, err := client.ListWorkers(ctx, "p", ListWorkersOptions{}); !errors.Is(err, ErrWorkerHeartbeatUnsupported) {
		t.Fatalf("ListWorkers = %v, want ErrWorkerHeartbeatUnsupported", err)
	}
	// Worker with WorkerPool fails fast on start on older servers.
	w := NewQueueClient(client).Queue("render").Worker("w", ignoreJob, WorkerOptions{
		PartitionKey: "ANY",
		WorkerPool:   &WorkerPoolOptions{Pool: "render", PartitionKeys: []string{"k"}},
	})
	if _, err := w.RunForever(ctx, 10*time.Millisecond); !errors.Is(err, ErrWorkerHeartbeatUnsupported) {
		t.Fatalf("QueueWorker.RunForever on older server = %v, want ErrWorkerHeartbeatUnsupported", err)
	}
	close(done)
	server.wait(t)

	// HTTP older server mapping.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"encoding":"ferricstore-json-v1","results":[{"status":"error","error":{"code":"error","message":"ERR unknown command 'FLOW.WORKER_HEARTBEAT'"}}]}`))
	}))
	defer srv.Close()
	httpClient, err := NewClientFromURL(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = httpClient.Close() }()
	if _, err := httpClient.WorkerHeartbeat(ctx, WorkerHeartbeatOptions{Pool: "p", Worker: "w", PartitionKeys: []string{"k"}}); !errors.Is(err, ErrWorkerHeartbeatUnsupported) {
		t.Fatalf("HTTP WorkerHeartbeat = %v, want ErrWorkerHeartbeatUnsupported", err)
	}
}

func TestWorkerPoolOffByDefaultAndMutualExclusionAndUniqueNames(t *testing.T) {
	exec := &fakeExecutor{value: []any{}}
	client := NewClientWithExecutor(exec)

	// Default worker sends ZERO heartbeat commands.
	handle := NewQueueClient(client).Queue("jobs").Worker("w", ignoreJob, WorkerOptions{}).Start(context.Background(), 10*time.Millisecond)
	time.Sleep(35 * time.Millisecond)
	handle.Stop()
	if _, err := handle.Join(); err != nil {
		t.Fatal(err)
	}
	for _, call := range exec.calls {
		if strings.HasPrefix(asString(call[0]), "FLOW.WORKER") {
			t.Fatalf("default worker sent unexpected heartbeat command: %#v", call)
		}
	}

	// Mutual exclusion with PreferPartitions / PreferPartitionsFunc.
	for _, opts := range []WorkerOptions{
		{PreferPartitions: []string{"a"}, WorkerPool: &WorkerPoolOptions{Pool: "p", PartitionKeys: []string{"a"}}},
		{PreferPartitionsFunc: func() []string { return []string{"a"} }, WorkerPool: &WorkerPoolOptions{Pool: "p", PartitionKeys: []string{"a"}}},
	} {
		if _, err := NewQueueClient(client).Queue("jobs").Worker("w", ignoreJob, opts).RunOnce(context.Background()); err == nil || !strings.Contains(err.Error(), "WorkerPool") {
			t.Fatalf("expected WorkerPool mutual exclusion error, got %v", err)
		}
	}

	// Unique default worker name per worker instance.
	q := NewQueueClient(client).Queue("jobs")
	w1 := q.Worker("gpu", ignoreJob, WorkerOptions{WorkerPool: &WorkerPoolOptions{Pool: "render", PartitionKeys: []string{"a"}}})
	w2 := q.Worker("gpu", ignoreJob, WorkerOptions{WorkerPool: &WorkerPoolOptions{Pool: "render", PartitionKeys: []string{"a"}}})
	if w1.Options.WorkerPool.Worker == "" || w2.Options.WorkerPool.Worker == "" || w1.Options.WorkerPool.Worker == w2.Options.WorkerPool.Worker {
		t.Fatalf("default WorkerPool names not unique: %q vs %q", w1.Options.WorkerPool.Worker, w2.Options.WorkerPool.Worker)
	}
}

func TestWorkerPoolSettlingFailureSlicingAndCleanDrainOrder(t *testing.T) {
	// Test slicing formula: min(16, 64 / max(1, len(PreferStates))).
	twenty := make([]string, 20)
	for i := range twenty {
		twenty[i] = fmt.Sprintf("p-%d", i)
	}
	for states, wantLen := range map[int]int{0: 16, 1: 16, 4: 16, 5: 12, 8: 8, 16: 4} {
		got := capAssignedPartitions(twenty, states)
		if len(got) != wantLen {
			t.Fatalf("capAssignedPartitions(20, %d) len = %d, want %d", states, len(got), wantLen)
		}
	}

	// Test Settling rules + failed periodic heartbeat keeps last list + Drain order:
	// held Flows settled FIRST, then FLOW.WORKER_LEAVE, and failing leave never fails Drain.
	var mu sync.Mutex
	var events []string
	var hbCount atomic.Int32
	handlerStarted := make(chan struct{}, 1)
	releaseHandler := make(chan struct{})
	var claimedOnce atomic.Bool

	exec := &funcExecutor{fn: func(_ context.Context, args []any) (any, error) {
		cmd := asString(args[0])
		switch cmd {
		case "FLOW.WORKER_HEARTBEAT":
			n := hbCount.Add(1)
			switch n {
			case 1:
				// Initial settling=true with no prior partitions -> adopt ["p1", "p2"].
				return map[string]any{"assigned_partitions": []any{"p1", "p2"}, "workers": int64(1), "epoch": int64(10), "settling": true}, nil
			case 2:
				// Subsequent settling=true with prior partitions -> MUST keep ["p1", "p2"], ignore ["p3"].
				return map[string]any{"assigned_partitions": []any{"p3"}, "workers": int64(1), "epoch": int64(11), "settling": true}, nil
			case 3:
				// Failed periodic heartbeat -> MUST keep ["p1", "p2"] and NOT stop claiming.
				return nil, errors.New("temporary heartbeat error")
			default:
				// Settling=false with SAME epoch=10 -> MUST adopt ["p2", "p4"]!
				return map[string]any{"assigned_partitions": []any{"p2", "p4"}, "workers": int64(2), "epoch": int64(10), "settling": false}, nil
			}
		case "FLOW.CLAIM_DUE":
			mu.Lock()
			events = append(events, fmt.Sprintf("claim:%v", preferenceOf(args)))
			mu.Unlock()
			if hbCount.Load() >= 4 && claimedOnce.CompareAndSwap(false, true) {
				return []any{
					map[string]any{"id": "j1", "type": "render", "state": "running", "run_state": "queued", "partition_key": "p2", "lease_token": "l1", "fencing_token": int64(1)},
				}, nil
			}
			return []any{}, nil
		case "FLOW.COMPLETE":
			mu.Lock()
			events = append(events, "complete:j1")
			mu.Unlock()
			return "OK", nil
		case "FLOW.WORKER_LEAVE":
			mu.Lock()
			events = append(events, "leave")
			mu.Unlock()
			// Leave error MUST NOT fail Drain/Join!
			return nil, errors.New("transient leave error")
		default:
			return "OK", nil
		}
	}}

	client := NewClientWithExecutor(exec)
	handle := NewQueueClient(client).Queue("render").Worker("gpu-1", func(ctx context.Context, job FlowRecord) error {
		select {
		case handlerStarted <- struct{}{}:
		default:
		}
		<-releaseHandler
		return nil
	}, WorkerOptions{
		PartitionKey: "ANY",
		WorkerPool: &WorkerPoolOptions{
			Pool:          "render",
			PartitionKeys: []string{"p1", "p2", "p3", "p4"},
			TTLMS:         1000, // interval = 333ms
			Worker:        "gpu-1",
		},
	}).Start(context.Background(), 50*time.Millisecond)

	// Wait until 4th heartbeat fires and handler is actively running j1.
	select {
	case <-handlerStarted:
	case <-time.After(5 * time.Second):
		handle.Stop()
		t.Fatal("timed out waiting for periodic heartbeats and handler start")
	}

	// Drain in background, then let handler complete so complete happens BEFORE leave.
	drainDone := make(chan error, 1)
	go func() {
		_, err := handle.Drain(DrainOptions{Timeout: 5 * time.Second})
		drainDone <- err
	}()
	time.Sleep(50 * time.Millisecond)
	close(releaseHandler)

	if err := <-drainDone; err != nil {
		t.Fatalf("Drain returned %v, want nil even when FLOW.WORKER_LEAVE fails", err)
	}

	mu.Lock()
	snapshot := append([]string(nil), events...)
	mu.Unlock()

	sawInitial := false
	sawSettledSameEpoch := false
	sawRejectedSettling := false
	completeIdx, leaveIdx := -1, -1
	for i, ev := range snapshot {
		if strings.Contains(ev, "p1 p2") {
			sawInitial = true
		}
		if strings.Contains(ev, "p3") {
			sawRejectedSettling = true
		}
		if strings.Contains(ev, "p2 p4") {
			sawSettledSameEpoch = true
		}
		if ev == "complete:j1" {
			completeIdx = i
		}
		if ev == "leave" {
			leaveIdx = i
		}
	}
	if !sawInitial || sawRejectedSettling || !sawSettledSameEpoch {
		t.Fatalf("unexpected preference evolution: initial=%v rejectedSettling=%v settledSameEpoch=%v events=%v",
			sawInitial, sawRejectedSettling, sawSettledSameEpoch, snapshot)
	}
	if completeIdx < 0 || leaveIdx < 0 || completeIdx >= leaveIdx {
		t.Fatalf("expected complete before leave: completeIdx=%d leaveIdx=%d events=%v", completeIdx, leaveIdx, snapshot)
	}
}

func TestPushSubscriptionRotatesSubscribeFirstThenUnsubscribeWithoutDropping(t *testing.T) {
	var oldSubID, newSubID uint64
	var newInitialCredits uint32
	var order []string
	var orderMu sync.Mutex
	record := func(step string) {
		orderMu.Lock()
		order = append(order, step)
		orderMu.Unlock()
	}

	server := startScriptedNativeServer(t, v0218Hello(pushHello, nil),
		func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
			for {
				frame, err := readNativeRequestFrame(reader)
				if err != nil {
					return nil
				}
				switch frame.opcode {
				case nativeOpFlowPushSubscribe:
					if len(frame.body) < 17 {
						return fmt.Errorf("short push subscribe body: %x", frame.body)
					}
					subID := uint64(frame.body[1])<<56 | uint64(frame.body[2])<<48 | uint64(frame.body[3])<<40 | uint64(frame.body[4])<<32 |
						uint64(frame.body[5])<<24 | uint64(frame.body[6])<<16 | uint64(frame.body[7])<<8 | uint64(frame.body[8])
					credits := uint32(frame.body[9])<<24 | uint32(frame.body[10])<<16 | uint32(frame.body[11])<<8 | uint32(frame.body[12])
					if oldSubID == 0 {
						oldSubID = subID
						record("subscribe:old")
						if err := writeOK(writer, frame); err != nil {
							return err
						}
					} else {
						newSubID = subID
						newInitialCredits = credits
						record("subscribe:new")
						if err := writeOK(writer, frame); err != nil {
							return err
						}
						// Old subscription still holds 2 remaining credits; deliver both so it drains
						// and triggers delayed UNSUBSCRIBE(old).
						if err := writeServerPushFrame(writer, pushJobsBody(oldSubID, [3]string{"old-drain-1", "p1", "l1"}, [3]string{"old-drain-2", "p1", "l2"})); err != nil {
							return err
						}
					}
				case nativeOpFlowPushCredit:
					subID := uint64(frame.body[1])<<56 | uint64(frame.body[2])<<48 | uint64(frame.body[3])<<40 | uint64(frame.body[4])<<32 |
						uint64(frame.body[5])<<24 | uint64(frame.body[6])<<16 | uint64(frame.body[7])<<8 | uint64(frame.body[8])
					if subID != newSubID {
						return fmt.Errorf("credit sent to sub %d, want active newSubID %d", subID, newSubID)
					}
					record("credit:new")
					if err := writeServerPushFrame(writer, pushJobsBody(newSubID, [3]string{"new-sub-job", "p2", "lease-new"})); err != nil {
						return err
					}
				case nativeOpFlowPushUnsubscribe:
					subID := uint64(frame.body[1])<<56 | uint64(frame.body[2])<<48 | uint64(frame.body[3])<<40 | uint64(frame.body[4])<<32 |
						uint64(frame.body[5])<<24 | uint64(frame.body[6])<<16 | uint64(frame.body[7])<<8 | uint64(frame.body[8])
					if subID == oldSubID {
						record("unsubscribe:old")
					} else {
						record("unsubscribe:new")
					}
					if err := writeOK(writer, frame); err != nil {
						return err
					}
				default:
					return fmt.Errorf("unexpected opcode %#x", frame.opcode)
				}
			}
		})

	client := newScriptedClient(t, server.addr)
	ctx := context.Background()
	sub, err := client.OpenPushSubscription(ctx, PushSubscriptionOptions{
		Claim: ClaimDueOptions{
			Type: "page", Worker: "artist-1", PartitionKey: "ANY", IncludeAttributes: Bool(false),
			PreferPartitions: []string{"p1"}, PreferStates: []string{"draw"},
		},
		InitialCredits: 2,
		MaxBatch:       2,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := sub.UpdatePreferences(ctx, []string{"p2"}, []string{"letter"}); err != nil {
		t.Fatal(err)
	}

	// Both draining jobs from oldSubID MUST arrive before oldSubID unsubscribes.
	b1, err := sub.Next(ctx)
	if err != nil || len(b1) != 2 || b1[0].ID != "old-drain-1" || b1[1].ID != "old-drain-2" {
		t.Fatalf("first batch = (%+v, %v), want old-drain-1 and old-drain-2", b1, err)
	}
	// Subsequent GrantCredits MUST go to newSubID and deliver new-sub-job.
	if err := sub.GrantCredits(ctx, 1); err != nil {
		t.Fatal(err)
	}
	b2, err := sub.Next(ctx)
	if err != nil || len(b2) != 1 || b2[0].ID != "new-sub-job" {
		t.Fatalf("second batch = (%+v, %v), want new-sub-job", b2, err)
	}
	if err := sub.Close(ctx); err != nil {
		t.Fatal(err)
	}
	_ = client.exec.(*NativeExecutor).Close()
	server.wait(t)

	if newInitialCredits != 0 {
		t.Fatalf("replacement subscribe initial_credits = %d, want 0", newInitialCredits)
	}
	orderMu.Lock()
	gotOrder := append([]string(nil), order...)
	orderMu.Unlock()
	if len(gotOrder) != 5 || gotOrder[0] != "subscribe:old" || gotOrder[1] != "subscribe:new" || gotOrder[len(gotOrder)-1] != "unsubscribe:new" {
		t.Fatalf("push rotation order = %v", gotOrder)
	}
	if !slicesContainsAll(gotOrder, "unsubscribe:old", "credit:new") {
		t.Fatalf("push rotation order missing expected steps: %v", gotOrder)
	}
}

func slicesContainsAll(list []string, wants ...string) bool {
	for _, want := range wants {
		found := false
		for _, item := range list {
			if item == want {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func writeServerPushFrame(writer *bufio.Writer, body []byte) error {
	frame := nativeFrame{
		opcode:    nativeOpFlowPushBatch,
		laneID:    0,
		requestID: 0,
	}
	return writeNativeCompactTestResponse(writer, frame, nativeStatusOK, body)
}
