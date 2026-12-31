package ferricstore

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

func TestPushSwitchDrainingCapBlocksAndWakes(t *testing.T) {
	openCapped := func(t *testing.T) (*FlowPushSubscription, chan uint64, chan uint64, chan []byte, func()) {
		t.Helper()
		subCh := make(chan uint64, 16)
		unsubCh := make(chan uint64, 16)
		pushCmdCh := make(chan []byte, 16)

		server := startScriptedNativeServer(t, v0218Hello(pushHello, nil),
			func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
				var writeMu sync.Mutex
				stopWriter := make(chan struct{})
				writerDone := make(chan struct{})
				go func() {
					defer close(writerDone)
					for {
						select {
						case <-stopWriter:
							return
						case body := <-pushCmdCh:
							writeMu.Lock()
							_ = writePushTestFrame(writer, body)
							writeMu.Unlock()
						}
					}
				}()
				defer func() {
					close(stopWriter)
					<-writerDone
				}()
				for {
					frame, err := readNativeRequestFrame(reader)
					if err != nil {
						return ignoreClosed(err)
					}
					switch frame.opcode {
					case nativeOpFlowPushSubscribe:
						id, _, err := decodePushSubscribeMeta(frame.body)
						if err != nil {
							return err
						}
						subCh <- id
						writeMu.Lock()
						err = writeOK(writer, frame)
						writeMu.Unlock()
						if err != nil {
							return err
						}
					case nativeOpFlowPushCredit:
					case nativeOpFlowPushUnsubscribe:
						id, err := decodePushUnsubscribeID(frame.body)
						if err != nil {
							return err
						}
						unsubCh <- id
						writeMu.Lock()
						err = writeOK(writer, frame)
						writeMu.Unlock()
						if err != nil {
							return err
						}
					default:
						return fmt.Errorf("unexpected opcode %#x", frame.opcode)
					}
				}
			})

		client := newScriptedClient(t, server.addr)
		sub, err := client.OpenPushSubscription(context.Background(), PushSubscriptionOptions{
			Claim: ClaimDueOptions{
				Type: "jobs", Worker: "w", PartitionKey: "ANY", IncludeAttributes: Bool(false),
				PreferPartitions: []string{"p-0"},
			},
			InitialCredits: 1,
			MaxBatch:       1,
		})
		if err != nil {
			t.Fatal(err)
		}
		sub.maxDraining = 2
		cleanup := func() {
			_ = sub.Close(context.Background())
			_ = client.exec.(*NativeExecutor).Close()
			server.wait(t)
		}
		return sub, subCh, unsubCh, pushCmdCh, cleanup
	}

	t.Run("WakesWhenDrainingSlotFrees", func(t *testing.T) {
		sub, subCh, unsubCh, pushCmdCh, cleanup := openCapped(t)
		defer cleanup()
		ctx := context.Background()

		id1 := <-subCh
		// Fill draining cap (2): sub1 draining (1 credit), sub2 draining (1 credit), sub3 active (1 credit).
		if err := sub.UpdatePreferences(ctx, []string{"p-1"}, nil); err != nil {
			t.Fatal(err)
		}
		<-subCh
		if err := sub.GrantCredits(ctx, 1); err != nil {
			t.Fatal(err)
		}
		if err := sub.UpdatePreferences(ctx, []string{"p-2"}, nil); err != nil {
			t.Fatal(err)
		}
		<-subCh
		if err := sub.GrantCredits(ctx, 1); err != nil {
			t.Fatal(err)
		}

		// Next switch MUST block because len(draining)==2 and active has 1 credit.
		rotDone := make(chan error, 1)
		go func() {
			rotDone <- sub.UpdatePreferences(ctx, []string{"p-3"}, nil)
		}()
		select {
		case err := <-rotDone:
			t.Fatalf("UpdatePreferences returned early (%v) while draining cap was full", err)
		case <-time.After(60 * time.Millisecond):
		}

		// Drain sub1 -> UNSUBSCRIBE(id1) frees a slot -> UpdatePreferences unblocks!
		pushCmdCh <- pushJobsBody(id1, [3]string{"j1", "p-0", "l1"})
		nextBatch(t, sub)
		select {
		case err := <-rotDone:
			if err != nil {
				t.Fatalf("UpdatePreferences after slot freed = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("UpdatePreferences did not wake when draining slot freed")
		}
		<-subCh
		if id := <-unsubCh; id != id1 {
			t.Fatalf("unsubscribed %d, want %d", id, id1)
		}
	})

	t.Run("WakesWhenActiveDrainsToZero", func(t *testing.T) {
		sub, subCh, _, pushCmdCh, cleanup := openCapped(t)
		defer cleanup()
		ctx := context.Background()

		<-subCh // id1
		if err := sub.UpdatePreferences(ctx, []string{"p-1"}, nil); err != nil {
			t.Fatal(err)
		}
		<-subCh // id2
		if err := sub.GrantCredits(ctx, 1); err != nil {
			t.Fatal(err)
		}
		if err := sub.UpdatePreferences(ctx, []string{"p-2"}, nil); err != nil {
			t.Fatal(err)
		}
		id3 := <-subCh
		if err := sub.GrantCredits(ctx, 1); err != nil {
			t.Fatal(err)
		}

		rotDone := make(chan error, 1)
		go func() {
			rotDone <- sub.UpdatePreferences(ctx, []string{"p-3"}, nil)
		}()
		select {
		case err := <-rotDone:
			t.Fatalf("UpdatePreferences returned early (%v)", err)
		case <-time.After(60 * time.Millisecond):
		}

		// Drain active (id3) to 0 -> switch no longer needs a draining slot and proceeds immediately!
		pushCmdCh <- pushJobsBody(id3, [3]string{"j3", "p-2", "l3"})
		nextBatch(t, sub)
		select {
		case err := <-rotDone:
			if err != nil {
				t.Fatalf("UpdatePreferences after active drained = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("UpdatePreferences did not wake when active drained to 0")
		}
		<-subCh
	})

	t.Run("RespectsContextCancelAndCloseUnsubscribesAll", func(t *testing.T) {
		sub, subCh, unsubCh, _, cleanup := openCapped(t)
		defer cleanup()
		ctx := context.Background()

		id1 := <-subCh
		if err := sub.UpdatePreferences(ctx, []string{"p-1"}, nil); err != nil {
			t.Fatal(err)
		}
		id2 := <-subCh
		if err := sub.GrantCredits(ctx, 1); err != nil {
			t.Fatal(err)
		}
		if err := sub.UpdatePreferences(ctx, []string{"p-2"}, nil); err != nil {
			t.Fatal(err)
		}
		id3 := <-subCh
		if err := sub.GrantCredits(ctx, 1); err != nil {
			t.Fatal(err)
		}

		// Context deadline while blocked on draining cap.
		shortCtx, shortCancel := context.WithTimeout(ctx, 50*time.Millisecond)
		err := sub.UpdatePreferences(shortCtx, []string{"p-3"}, nil)
		shortCancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("UpdatePreferences with short timeout = %v, want DeadlineExceeded", err)
		}

		// Close MUST unblock a waiting UpdatePreferences AND unsubscribe active + all draining subs!
		rotDone := make(chan error, 1)
		go func() {
			rotDone <- sub.UpdatePreferences(ctx, []string{"p-3"}, nil)
		}()
		time.Sleep(40 * time.Millisecond)

		if err := sub.Close(ctx); err != nil {
			t.Fatalf("Close = %v", err)
		}
		select {
		case err := <-rotDone:
			if !errors.Is(err, ErrFlowPushClosed) {
				t.Fatalf("blocked UpdatePreferences after Close = %v, want ErrFlowPushClosed", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Close deadlocked blocked UpdatePreferences")
		}

		gotUnsubs := make(map[uint64]bool, 3)
		for range 3 {
			select {
			case id := <-unsubCh:
				gotUnsubs[id] = true
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for all 3 unsubscribes on Close, got %v", gotUnsubs)
			}
		}
		if !gotUnsubs[id1] || !gotUnsubs[id2] || !gotUnsubs[id3] {
			t.Fatalf("Close unsubscribed %v, want all of {%d, %d, %d}", gotUnsubs, id1, id2, id3)
		}
		sub.exec.push.mu.Lock()
		remaining := len(sub.exec.push.subs)
		sub.exec.push.mu.Unlock()
		if remaining != 0 {
			t.Fatalf("push router still holds %d entries after Close", remaining)
		}
	})
}

func TestPushWorkerPoolHeartbeatNeverStallsWhenDrainingCapFull(t *testing.T) {
	subCh := make(chan uint64, 16)
	pushCmdCh := make(chan []byte, 16)

	server := startScriptedNativeServer(t, v0218Hello(pushHello, nil),
		func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
			var writeMu sync.Mutex
			stopWriter := make(chan struct{})
			writerDone := make(chan struct{})
			go func() {
				defer close(writerDone)
				for {
					select {
					case <-stopWriter:
						return
					case body := <-pushCmdCh:
						writeMu.Lock()
						_ = writePushTestFrame(writer, body)
						writeMu.Unlock()
					}
				}
			}()
			defer func() {
				close(stopWriter)
				<-writerDone
			}()
			for {
				frame, err := readNativeRequestFrame(reader)
				if err != nil {
					return ignoreClosed(err)
				}
				switch frame.opcode {
				case nativeOpFlowPushSubscribe:
					id, _, err := decodePushSubscribeMeta(frame.body)
					if err != nil {
						return err
					}
					subCh <- id
					writeMu.Lock()
					err = writeOK(writer, frame)
					writeMu.Unlock()
					if err != nil {
						return err
					}
				case nativeOpFlowPushCredit:
				case nativeOpFlowPushUnsubscribe:
					writeMu.Lock()
					err = writeOK(writer, frame)
					writeMu.Unlock()
					if err != nil {
						return err
					}
				default:
					return fmt.Errorf("unexpected opcode %#x", frame.opcode)
				}
			}
		})

	pushClient := newScriptedClient(t, server.addr)
	ctx := context.Background()
	sub, err := pushClient.OpenPushSubscription(ctx, PushSubscriptionOptions{
		Claim: ClaimDueOptions{
			Type: "jobs", Worker: "w", PartitionKey: "ANY", IncludeAttributes: Bool(false),
			PreferPartitions: []string{"p-0"},
		},
		InitialCredits: 1,
		MaxBatch:       1,
	})
	if err != nil {
		t.Fatal(err)
	}
	sub.maxDraining = 1
	id1 := <-subCh

	// Fill the single draining slot (id1) and give active (id2) 1 credit so any further switch blocks!
	if err := sub.UpdatePreferences(ctx, []string{"p-1"}, nil); err != nil {
		t.Fatal(err)
	}
	<-subCh
	if err := sub.GrantCredits(ctx, 1); err != nil {
		t.Fatal(err)
	}

	// Attach a workerPoolKeeper with fast heartbeats (1000ms TTL -> 333ms interval) whose
	// assignments change every heartbeat. Heartbeats MUST keep firing even while switch is blocked!
	var hbCount atomic.Int32
	hbExec := &funcExecutor{fn: func(_ context.Context, args []any) (any, error) {
		switch asString(args[0]) {
		case "FLOW.WORKER_HEARTBEAT":
			n := hbCount.Add(1)
			part := fmt.Sprintf("p-%d", n%4)
			if n >= 4 {
				part = "p-final"
			}
			return map[string]any{
				"assigned_partitions": []any{part},
				"workers":             int64(2),
				"epoch":               int64(n),
				"settling":            false,
			}, nil
		case "FLOW.WORKER_LEAVE":
			return "OK", nil
		default:
			return "OK", nil
		}
	}}
	poolClient := NewClientWithExecutor(hbExec)
	pool, err := startWorkerPoolKeeper(ctx, poolClient, "w", WorkerPoolOptions{
		Pool:          "pool",
		PartitionKeys: []string{"p-0", "p-1", "p-2", "p-3", "p-final"},
		TTLMS:         1_000,
		Worker:        "w-1",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	sub.attachPoolKeeper(pool)

	// Wait until >= 4 heartbeats have fired while draining slot is STILL blocked!
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && hbCount.Load() < 4 {
		time.Sleep(30 * time.Millisecond)
	}
	if hbCount.Load() < 4 {
		_ = sub.Close(ctx)
		t.Fatalf("heartbeat loop stalled while push switch waited on draining cap: only %d heartbeats", hbCount.Load())
	}

	// Now drain id1 -> coalesced async pool update MUST immediately rotate to ["p-final"]!
	pushCmdCh <- pushJobsBody(id1, [3]string{"j1", "p-0", "l1"})
	nextBatch(t, sub)

	select {
	case <-subCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for coalesced pool switch after draining slot freed")
	}
	waitDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(waitDeadline) {
		sub.mu.Lock()
		got := append([]string(nil), sub.currentPreferPartitions...)
		sub.mu.Unlock()
		if reflect.DeepEqual(got, []string{"p-final"}) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	sub.mu.Lock()
	finalPrefs := append([]string(nil), sub.currentPreferPartitions...)
	sub.mu.Unlock()
	if !reflect.DeepEqual(finalPrefs, []string{"p-final"}) {
		t.Fatalf("final preferred partitions = %v, want [p-final]", finalPrefs)
	}

	if err := sub.Close(ctx); err != nil {
		t.Fatal(err)
	}
	_ = pushClient.exec.(*NativeExecutor).Close()
	server.wait(t)
}

func TestWorkerPoolMemberNameUTF8AndSettlingFromEmpty(t *testing.T) {
	// 1. Explicit worker name preserved verbatim.
	explicit := "explicit-worker-日本語-🚀"
	if got := resolveWorkerPoolMemberName(explicit, "ignored"); got != explicit {
		t.Fatalf("explicit member name = %q, want %q", got, explicit)
	}

	// 2. Generated names append random bytes, stay <= 256 bytes, and never split multibyte UTF-8!
	for name, prefix := range map[string]string{
		"empty":          "",
		"short ascii":    "gpu",
		"2-byte UTF-8":   strings.Repeat("é", 150), // 300 bytes
		"3-byte UTF-8":   strings.Repeat("日", 100), // 300 bytes
		"4-byte UTF-8":   strings.Repeat("🚀", 80),  // 320 bytes
		"mixed boundary": "a" + strings.Repeat("🚀", 60),
	} {
		t.Run(name, func(t *testing.T) {
			a := resolveWorkerPoolMemberName("", prefix)
			b := resolveWorkerPoolMemberName("", prefix)
			if a == b {
				t.Fatalf("generated names collided: %q", a)
			}
			for _, candidate := range []string{a, b} {
				if len(candidate) == 0 || len(candidate) > maxWorkerPoolNameBytes {
					t.Fatalf("name len = %d, want 1..%d (%q)", len(candidate), maxWorkerPoolNameBytes, candidate)
				}
				if !utf8.ValidString(candidate) {
					t.Fatalf("generated name has invalid UTF-8: %x", []byte(candidate))
				}
			}
		})
	}

	// 3. Settling rule adopts settling=true when current assigned slice is empty,
	//    even AFTER an earlier non-empty slice became empty.
	var notified [][]string
	k := &workerPoolKeeper{
		onChange: func(assigned []string) {
			notified = append(notified, append([]string(nil), assigned...))
		},
	}

	// Initially empty + settling=true -> adopt ["p1"].
	if updated, cb, ok := k.applyHeartbeat(WorkerHeartbeatResult{AssignedPartitions: []string{"p1"}, Settling: true}); !ok {
		t.Fatal("expected initial settling=true from empty to adopt")
	} else {
		cb(updated)
	}
	// Non-empty ["p1"] + settling=true -> keep ["p1"], ignore ["p2"].
	if _, _, ok := k.applyHeartbeat(WorkerHeartbeatResult{AssignedPartitions: []string{"p2"}, Settling: true}); ok {
		t.Fatal("settling=true overwrote non-empty assigned partitions")
	}
	// Settled heartbeat shrinks assigned to empty [] -> adopt [].
	if updated, cb, ok := k.applyHeartbeat(WorkerHeartbeatResult{AssignedPartitions: nil, Settling: false}); !ok {
		t.Fatal("expected settled empty assignment to update")
	} else {
		cb(updated)
	}
	// Now empty AGAIN + settling=true -> MUST adopt ["p3"]!
	if updated, cb, ok := k.applyHeartbeat(WorkerHeartbeatResult{AssignedPartitions: []string{"p3"}, Settling: true}); !ok {
		t.Fatal("expected settling=true after empty slice to adopt")
	} else {
		cb(updated)
	}
	wantNotified := [][]string{{"p1"}, nil, {"p3"}}
	if !reflect.DeepEqual(notified, wantNotified) {
		t.Fatalf("notified sequence = %#v, want %#v", notified, wantNotified)
	}

	// 4. Heartbeat loop survives consecutive errors without dying and recovers on next success.
	var calls atomic.Int32
	recovered := make(chan []string, 1)
	exec := &funcExecutor{fn: func(_ context.Context, args []any) (any, error) {
		switch asString(args[0]) {
		case "FLOW.WORKER_HEARTBEAT":
			n := calls.Add(1)
			switch n {
			case 1:
				return map[string]any{"assigned_partitions": []any{"p1"}, "workers": int64(1), "epoch": int64(1), "settling": false}, nil
			case 2, 3:
				return nil, errors.New("transient server error")
			default:
				return map[string]any{"assigned_partitions": []any{"p1", "p2"}, "workers": int64(1), "epoch": int64(2), "settling": false}, nil
			}
		case "FLOW.WORKER_LEAVE":
			return "OK", nil
		default:
			return "OK", nil
		}
	}}
	keeper, err := startWorkerPoolKeeper(context.Background(), NewClientWithExecutor(exec), "w", WorkerPoolOptions{
		Pool:          "pool",
		PartitionKeys: []string{"p1", "p2"},
		TTLMS:         1_000,
		Worker:        "w-1",
	}, nil, func(assigned []string) {
		select {
		case recovered <- assigned:
		default:
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer keeper.stopAndLeave()

	select {
	case got := <-recovered:
		if !reflect.DeepEqual(got, []string{"p1", "p2"}) {
			t.Fatalf("recovered assignment = %v, want [p1 p2]", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("heartbeat loop died after errors (calls=%d)", calls.Load())
	}
}
