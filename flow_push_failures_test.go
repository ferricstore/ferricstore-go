package ferricstore

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type unitWarnCapture struct {
	mu      sync.Mutex
	records []unitWarnRecord
}

type unitWarnRecord struct {
	level   slog.Level
	message string
	attrs   map[string]string
}

func (c *unitWarnCapture) Enabled(_ context.Context, level slog.Level) bool {
	return level >= slog.LevelWarn
}

func (c *unitWarnCapture) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]string)
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.String()
		return true
	})
	c.mu.Lock()
	c.records = append(c.records, unitWarnRecord{level: r.Level, message: r.Message, attrs: attrs})
	c.mu.Unlock()
	return nil
}

func (c *unitWarnCapture) WithAttrs(_ []slog.Attr) slog.Handler { return c }
func (c *unitWarnCapture) WithGroup(_ string) slog.Handler      { return c }

func (c *unitWarnCapture) snapshot() []unitWarnRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]unitWarnRecord(nil), c.records...)
}

func TestPushPoolSwitchRefusedRetriesOncePerHeartbeatAndLogsOnce(t *testing.T) {
	var refuse atomic.Bool
	var replaceAttempts atomic.Int32
	var totalSubscribes atomic.Int32

	server := startScriptedNativeServer(t, v0218Hello(pushHello, nil),
		func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
			for {
				frame, err := readNativeRequestFrame(reader)
				if err != nil {
					return ignoreClosed(err)
				}
				switch frame.opcode {
				case nativeOpFlowPushSubscribe:
					n := totalSubscribes.Add(1)
					if n > 1 {
						replaceAttempts.Add(1)
						if refuse.Load() {
							if err := writeNativeTestResponse(writer, frame, nativeStatusError, []byte("ERR too many active push subscriptions")); err != nil {
								return err
							}
							continue
						}
					}
					if err := writeOK(writer, frame); err != nil {
						return err
					}
				case nativeOpFlowPushUnsubscribe:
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
			Type: "jobs", Worker: "w", PartitionKey: "ANY", IncludeAttributes: Bool(false),
			PreferPartitions: []string{"p-0", "p-1"},
		},
		InitialCredits: 0,
		MaxBatch:       1,
	})
	if err != nil {
		t.Fatal(err)
	}
	initialID := sub.ID()

	capture := &unitWarnCapture{}
	keeper := &workerPoolKeeper{
		client:   NewClientWithExecutor(&fakeExecutor{value: "OK"}),
		pool:     "render",
		worker:   "gpu-1",
		logger:   slog.New(capture),
		assigned: []string{"p-0", "p-1"},
		done:     make(chan struct{}),
		cancel:   func() {},
	}
	close(keeper.done)
	sub.attachPoolKeeper(keeper)

	driveHeartbeat := func(assigned []string) {
		t.Helper()
		updated, cb, ok := keeper.applyHeartbeat(WorkerHeartbeatResult{
			AssignedPartitions: assigned,
			Settling:           false,
		})
		if !ok || cb == nil {
			t.Fatalf("expected adopted heartbeat for %v to invoke callback", assigned)
		}
		cb(updated)
		sub.waitBackgroundTasks(ctx)
	}

	// Refuse 5 consecutive heartbeats returning the same new assignment ["p-0"].
	refuse.Store(true)
	for i := range 5 {
		driveHeartbeat([]string{"p-0"})
		if got := replaceAttempts.Load(); got != int32(i+1) {
			t.Fatalf("after heartbeat %d while refused: replaceAttempts = %d, want %d (exactly 1 per heartbeat)", i+1, got, i+1)
		}
		if sub.ID() != initialID {
			t.Fatalf("sub.ID() changed to %d while refused, want %d", sub.ID(), initialID)
		}
	}
	warns := capture.snapshot()
	if len(warns) != 1 {
		t.Fatalf("warning count across 5 consecutive refused heartbeats = %d (%+v), want 1", len(warns), warns)
	}
	if warns[0].attrs["reason"] != "server_error" || warns[0].attrs["pool"] != "render" || warns[0].attrs["worker"] != "gpu-1" {
		t.Fatalf("unexpected warning attrs = %+v", warns[0].attrs)
	}
	if strings.Contains(warns[0].message, "too many") || strings.Contains(warns[0].attrs["reason"], "too many") {
		t.Fatalf("warning leaked raw server error text: %+v", warns[0])
	}

	// Room opens up: next heartbeat returning the EXACT SAME ["p-0"] MUST retry and switch!
	refuse.Store(false)
	driveHeartbeat([]string{"p-0"})
	if got := replaceAttempts.Load(); got != 6 {
		t.Fatalf("replaceAttempts after room opened = %d, want 6", got)
	}
	switchedID := sub.ID()
	if switchedID == initialID {
		t.Fatalf("sub stayed stuck on %d after room opened", initialID)
	}
	sub.mu.Lock()
	applied := append([]string(nil), sub.currentPreferPartitions...)
	sub.mu.Unlock()
	if !reflect.DeepEqual(applied, []string{"p-0"}) {
		t.Fatalf("applied partitions = %v, want [p-0]", applied)
	}

	// Identical heartbeat once applied matches must be a pure no-op.
	driveHeartbeat([]string{"p-0"})
	if got := replaceAttempts.Load(); got != 6 {
		t.Fatalf("no-op heartbeat attempted unexpected switch: replaceAttempts = %d, want 6", got)
	}

	// Warning flag must have reset after success: a new refusal streak logs once again.
	refuse.Store(true)
	driveHeartbeat([]string{"p-1"})
	driveHeartbeat([]string{"p-1"})
	if got := replaceAttempts.Load(); got != 8 {
		t.Fatalf("replaceAttempts during second refusal streak = %d, want 8", got)
	}
	if warns = capture.snapshot(); len(warns) != 2 {
		t.Fatalf("warning count after second refusal streak = %d, want 2", len(warns))
	}

	// Desired reverting to already-applied ["p-0"] is a no-op and resets the warning flag.
	driveHeartbeat([]string{"p-0"})
	if got := replaceAttempts.Load(); got != 8 {
		t.Fatalf("reverting to applied attempted unexpected switch: %d", got)
	}
	driveHeartbeat([]string{"p-1"})
	if warns = capture.snapshot(); len(warns) != 3 {
		t.Fatalf("warning count after revert-reset and new refusal = %d, want 3", len(warns))
	}

	if err := sub.Close(ctx); err != nil {
		t.Fatal(err)
	}
	_ = client.exec.(*NativeExecutor).Close()
	server.wait(t)
}

func TestPushPoolSwitchDrainingSlotTimeoutLogsOnceAndRetriesNextHeartbeat(t *testing.T) {
	subCh := make(chan uint64, 8)
	pushCmdCh := make(chan []byte, 8)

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

	client := newScriptedClient(t, server.addr)
	ctx := context.Background()
	sub, err := client.OpenPushSubscription(ctx, PushSubscriptionOptions{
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
	sub.poolRotateTimeout = 60 * time.Millisecond
	id1 := <-subCh

	// Fill the single draining slot (id1) and give active (id2) 1 credit so switches wait on draining cap.
	if err := sub.UpdatePreferences(ctx, []string{"p-1"}, nil); err != nil {
		t.Fatal(err)
	}
	id2 := <-subCh
	if err := sub.GrantCredits(ctx, 1); err != nil {
		t.Fatal(err)
	}

	capture := &unitWarnCapture{}
	keeper := &workerPoolKeeper{
		client:   NewClientWithExecutor(&fakeExecutor{value: "OK"}),
		pool:     "drain-pool",
		worker:   "w-1",
		logger:   slog.New(capture),
		assigned: []string{"p-1"},
		done:     make(chan struct{}),
		cancel:   func() {},
	}
	close(keeper.done)
	sub.attachPoolKeeper(keeper)

	// Three heartbeats while draining cap is full: each times out once, never tight-loops,
	// sends no SUBSCRIBE, keeps id2 active, and logs strictly ONE warning.
	for range 3 {
		updated, cb, ok := keeper.applyHeartbeat(WorkerHeartbeatResult{AssignedPartitions: []string{"p-2"}})
		if !ok {
			t.Fatal("expected adopted heartbeat callback")
		}
		cb(updated)
		sub.waitBackgroundTasks(ctx)
	}
	if sub.ID() != id2 {
		t.Fatalf("sub.ID() = %d after draining-slot timeouts, want %d", sub.ID(), id2)
	}
	select {
	case id := <-subCh:
		t.Fatalf("unexpected SUBSCRIBE(%d) while draining cap was full", id)
	default:
	}
	warns := capture.snapshot()
	if len(warns) != 1 || warns[0].attrs["reason"] != "deadline_exceeded" {
		t.Fatalf("draining-slot timeout warnings = %+v, want 1 with reason=deadline_exceeded", warns)
	}

	// Drain id1 to free the draining slot -> next heartbeat with SAME ["p-2"] retries and switches!
	pushCmdCh <- pushJobsBody(id1, [3]string{"j1", "p-0", "l1"})
	nextBatch(t, sub)
	updated, cb, ok := keeper.applyHeartbeat(WorkerHeartbeatResult{AssignedPartitions: []string{"p-2"}})
	if !ok {
		t.Fatal("expected adopted heartbeat callback after draining slot freed")
	}
	cb(updated)
	sub.waitBackgroundTasks(ctx)

	select {
	case id3 := <-subCh:
		if sub.ID() != id3 {
			t.Fatalf("sub.ID() = %d, want switched %d", sub.ID(), id3)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for retry SUBSCRIBE after draining slot freed")
	}

	if err := sub.Close(ctx); err != nil {
		t.Fatal(err)
	}
	_ = client.exec.(*NativeExecutor).Close()
	server.wait(t)
}

func TestPushSwitchReplacementSubscribeCleanupContract(t *testing.T) {
	t.Run("TimeoutSendsNoReplyUnsubscribeWithFreshContextAndKeepsConnectionAlive", func(t *testing.T) {
		type unsubEvent struct {
			id    uint64
			flags byte
		}
		subCh := make(chan uint64, 8)
		unsubCh := make(chan unsubEvent, 8)
		releaseLateReply := make(chan struct{})
		lateReplyDone := make(chan struct{})

		server := startScriptedNativeServer(t, v0218Hello(pushHello, nil),
			func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
				var writeMu sync.Mutex
				subNum := 0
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
						subNum++
						subCh <- id
						if subNum == 2 {
							// Delay the reply for replacement sub 2 until AFTER the caller times out
							// and cleanup UNSUBSCRIBE arrives on the still-live connection.
							delayed := frame
							go func() {
								defer close(lateReplyDone)
								<-releaseLateReply
								writeMu.Lock()
								_ = writeOK(writer, delayed)
								writeMu.Unlock()
							}()
							continue
						}
						writeMu.Lock()
						err = writeOK(writer, frame)
						writeMu.Unlock()
						if err != nil {
							return err
						}
					case nativeOpFlowPushUnsubscribe:
						id, err := decodePushUnsubscribeID(frame.body)
						if err != nil {
							return err
						}
						unsubCh <- unsubEvent{id: id, flags: frame.flags}
						if frame.flags&nativeFlagNoReply == 0 {
							writeMu.Lock()
							err = writeOK(writer, frame)
							writeMu.Unlock()
							if err != nil {
								return err
							}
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
				Type: "jobs", Worker: "w", PartitionKey: "ANY", IncludeAttributes: Bool(false),
				PreferPartitions: []string{"p-0"},
			},
			InitialCredits: 0,
			MaxBatch:       1,
		})
		if err != nil {
			t.Fatal(err)
		}
		sub1 := <-subCh

		// Force replacement SUBSCRIBE(sub2) to time out on a short caller ctx.
		shortCtx, shortCancel := context.WithTimeout(ctx, 80*time.Millisecond)
		err = sub.UpdatePreferences(shortCtx, []string{"p-1"}, nil)
		shortCancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("timed-out UpdatePreferences = %v, want context.DeadlineExceeded", err)
		}
		sub2 := <-subCh
		if sub2 <= sub1 {
			t.Fatalf("replacement subID %d not strictly greater than %d", sub2, sub1)
		}
		if sub.ID() != sub1 {
			t.Fatalf("sub.ID() changed to %d after timed-out switch, want %d", sub.ID(), sub1)
		}

		// Cleanup UNSUBSCRIBE(sub2) MUST arrive via fresh background context BEFORE late reply is released!
		select {
		case ev := <-unsubCh:
			if ev.id != sub2 || ev.flags != nativeFlagCustomPayload|nativeFlagNoReply {
				t.Fatalf("cleanup unsubscribe = %+v, want id=%d no-reply custom payload", ev, sub2)
			}
		case <-time.After(2 * time.Second):
			close(releaseLateReply)
			t.Fatal("timed out waiting for best-effort cleanup UNSUBSCRIBE(sub2)")
		}

		// Deliver the late SUBSCRIBE(sub2) reply -> connection must stay alive and accept 3 more switches!
		close(releaseLateReply)
		<-lateReplyDone

		prevID := sub2
		for _, part := range []string{"p-1", "p-2", "p-3"} {
			if err := sub.UpdatePreferences(ctx, []string{part}, nil); err != nil {
				t.Fatalf("post-timeout UpdatePreferences(%q) = %v", part, err)
			}
			gotID := <-subCh
			if gotID <= prevID {
				t.Fatalf("subID %d reused or non-monotonic after %d", gotID, prevID)
			}
			prevID = gotID
		}

		if err := sub.Close(ctx); err != nil {
			t.Fatal(err)
		}
		_ = client.exec.(*NativeExecutor).Close()
		server.wait(t)
	})

	t.Run("DefinitiveRefusalDoesNotSendCleanupUnsubscribe", func(t *testing.T) {
		var sawUnexpectedUnsub atomic.Bool
		server := startScriptedNativeServer(t, v0218Hello(pushHello, nil),
			func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
				subCount := 0
				for {
					frame, err := readNativeRequestFrame(reader)
					if err != nil {
						return ignoreClosed(err)
					}
					switch frame.opcode {
					case nativeOpFlowPushSubscribe:
						subCount++
						if subCount == 1 {
							if err := writeOK(writer, frame); err != nil {
								return err
							}
							continue
						}
						if err := writeNativeTestResponse(writer, frame, nativeStatusError, []byte("ERR too many active push subscriptions")); err != nil {
							return err
						}
					case nativeOpPing:
						if err := writeNativeTestResponse(writer, frame, nativeStatusOK, []byte("PONG")); err != nil {
							return err
						}
					case nativeOpFlowPushUnsubscribe:
						id, _ := decodePushUnsubscribeID(frame.body)
						if id != 1 {
							sawUnexpectedUnsub.Store(true)
						}
						if frame.flags&nativeFlagNoReply == 0 {
							if err := writeOK(writer, frame); err != nil {
								return err
							}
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
				Type: "jobs", Worker: "w", PartitionKey: "ANY", IncludeAttributes: Bool(false),
				PreferPartitions: []string{"p-0"},
			},
			InitialCredits: 0,
			MaxBatch:       1,
		})
		if err != nil {
			t.Fatal(err)
		}
		var refused NativeError
		if err := sub.UpdatePreferences(ctx, []string{"p-1"}, nil); !errors.As(err, &refused) {
			t.Fatalf("refused UpdatePreferences = %v, want NativeError", err)
		}
		// Flush the wire with PING so any spurious UNSUBSCRIBE(2) would be seen before asserting.
		if _, err := client.Ping(ctx); err != nil {
			t.Fatalf("Ping after refused switch: %v", err)
		}
		if sawUnexpectedUnsub.Load() {
			t.Fatal("definitive NativeError refusal sent unexpected cleanup UNSUBSCRIBE")
		}
		if err := sub.Close(ctx); err != nil {
			t.Fatal(err)
		}
		_ = client.exec.(*NativeExecutor).Close()
		server.wait(t)
	})

	t.Run("BrokenTransportDoesNotSendCleanupUnsubscribe", func(t *testing.T) {
		server := startScriptedNativeServer(t, v0218Hello(pushHello, nil),
			func(reader *bufio.Reader, writer *bufio.Writer, conn net.Conn) error {
				subCount := 0
				for {
					frame, err := readNativeRequestFrame(reader)
					if err != nil {
						return ignoreClosed(err)
					}
					if frame.opcode == nativeOpFlowPushSubscribe {
						subCount++
						if subCount == 1 {
							if err := writeOK(writer, frame); err != nil {
								return err
							}
							continue
						}
						return conn.Close()
					}
				}
			})

		client := newScriptedClient(t, server.addr)
		ctx := context.Background()
		sub, err := client.OpenPushSubscription(ctx, PushSubscriptionOptions{
			Claim: ClaimDueOptions{
				Type: "jobs", Worker: "w", PartitionKey: "ANY", IncludeAttributes: Bool(false),
				PreferPartitions: []string{"p-0"},
			},
			InitialCredits: 0,
			MaxBatch:       1,
		})
		if err != nil {
			t.Fatal(err)
		}
		err = sub.UpdatePreferences(ctx, []string{"p-1"}, nil)
		if err == nil {
			t.Fatal("expected error when transport closes during replacement SUBSCRIBE")
		}
		exec := client.exec.(*NativeExecutor)
		if exec.shouldCleanupFailedSubscribe(err, sub.conn) {
			t.Fatalf("shouldCleanupFailedSubscribe(%v) = true on broken transport, want false", err)
		}
		_ = exec.Close()
		server.wait(t)
	})

	t.Run("PushSwitchErrorReasonFixedLabels", func(t *testing.T) {
		cases := []struct {
			err  error
			want string
		}{
			{nil, "none"},
			{ErrFlowPushConnectionLost, "connection_lost"},
			{ErrFlowPushClosed, "closed"},
			{ErrFlowPushUnsupported, "unsupported"},
			{ErrClaimPreferenceUnsupported, "unsupported"},
			{ErrClaimStatePreferenceUnsupported, "unsupported"},
			{context.DeadlineExceeded, "deadline_exceeded"},
			{context.Canceled, "context_canceled"},
			{NativeError{Status: nativeStatusError, Value: "ERR secret-token-123"}, "server_error"},
			{NativeError{Status: nativeStatusAuth, Value: "ERR auth secret-password"}, "auth_or_permission"},
			{io.EOF, "transport_error"},
		}
		for _, tc := range cases {
			if got := pushSwitchErrorReason(tc.err); got != tc.want {
				t.Errorf("pushSwitchErrorReason(%v) = %q, want %q", tc.err, got, tc.want)
			}
		}
	})
}
