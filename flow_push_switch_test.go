package ferricstore

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func decodePushSubscribeMeta(body []byte) (subID uint64, credits uint32, err error) {
	if len(body) < 17 || body[0] != nativeCompactFlowPushSubscribeRequest {
		return 0, 0, fmt.Errorf("malformed FLOW.PUSH.SUBSCRIBE body: %x", body)
	}
	return binary.BigEndian.Uint64(body[1:9]), binary.BigEndian.Uint32(body[9:13]), nil
}

func decodePushCreditMeta(body []byte) (subID uint64, credits uint32, err error) {
	if len(body) < 13 || body[0] != nativeCompactFlowPushCreditRequest {
		return 0, 0, fmt.Errorf("malformed FLOW.PUSH.CREDIT body: %x", body)
	}
	return binary.BigEndian.Uint64(body[1:9]), binary.BigEndian.Uint32(body[9:13]), nil
}

func decodePushUnsubscribeID(body []byte) (uint64, error) {
	if len(body) < 9 || body[0] != nativeCompactFlowPushUnsubscribeRequest {
		return 0, fmt.Errorf("malformed FLOW.PUSH.UNSUBSCRIBE body: %x", body)
	}
	return binary.BigEndian.Uint64(body[1:9]), nil
}

func TestPushSwitchZeroInitialCreditsAndDelayedUnsubscribe(t *testing.T) {
	type subEvent struct {
		id      uint64
		credits uint32
	}
	type creditEvent struct {
		id      uint64
		credits uint32
	}
	subCh := make(chan subEvent, 8)
	creditCh := make(chan creditEvent, 8)
	unsubCh := make(chan uint64, 8)
	pushCmdCh := make(chan []byte, 16)

	server := startScriptedNativeServer(t, v0218Hello(pushHello, nil),
		func(reader *bufio.Reader, writer *bufio.Writer, conn net.Conn) error {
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
					id, credits, err := decodePushSubscribeMeta(frame.body)
					if err != nil {
						return err
					}
					subCh <- subEvent{id: id, credits: credits}
					writeMu.Lock()
					err = writeOK(writer, frame)
					writeMu.Unlock()
					if err != nil {
						return err
					}
				case nativeOpFlowPushCredit:
					id, credits, err := decodePushCreditMeta(frame.body)
					if err != nil {
						return err
					}
					creditCh <- creditEvent{id: id, credits: credits}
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
	ctx := context.Background()
	sub, err := client.OpenPushSubscription(ctx, PushSubscriptionOptions{
		Claim: ClaimDueOptions{
			Type: "jobs", Worker: "w", PartitionKey: "ANY", IncludeAttributes: Bool(false),
			PreferPartitions: []string{"p-0"},
		},
		InitialCredits: 3,
		MaxBatch:       2,
	})
	if err != nil {
		t.Fatal(err)
	}
	sub1 := <-subCh
	if sub1.credits != 3 {
		t.Fatalf("sub1 initial credits = %d, want 3", sub1.credits)
	}

	// Switch 1: sub2 MUST subscribe with InitialCredits=0; sub1 stays draining with 3 credits.
	if err := sub.UpdatePreferences(ctx, []string{"p-1"}, nil); err != nil {
		t.Fatal(err)
	}
	sub2 := <-subCh
	if sub2.credits != 0 {
		t.Fatalf("sub2 initial credits = %d, want 0", sub2.credits)
	}
	select {
	case id := <-unsubCh:
		t.Fatalf("prematurely unsubscribed sub %d while it still had 3 credits", id)
	case <-time.After(40 * time.Millisecond):
	}

	// Deliver 2 of 3 credits on sub1: still 1 credit left -> MUST NOT unsubscribe yet.
	pushCmdCh <- pushJobsBody(sub1.id, [3]string{"j1", "p-0", "l1"}, [3]string{"j2", "p-0", "l2"})
	b1 := nextBatch(t, sub)
	if len(b1) != 2 {
		t.Fatalf("b1 = %+v, want 2 jobs", b1)
	}
	select {
	case id := <-unsubCh:
		t.Fatalf("prematurely unsubscribed sub %d with 1 credit remaining", id)
	case <-time.After(40 * time.Millisecond):
	}

	// GrantCredits MUST go to active sub2, NOT draining sub1.
	if err := sub.GrantCredits(ctx, 2); err != nil {
		t.Fatal(err)
	}
	gr := <-creditCh
	if gr.id != sub2.id || gr.credits != 2 {
		t.Fatalf("GrantCredits went to (%d, %d), want (%d, 2)", gr.id, gr.credits, sub2.id)
	}

	// Deliver final 1 credit on sub1 -> triggers delayed async UNSUBSCRIBE(sub1).
	pushCmdCh <- pushJobsBody(sub1.id, [3]string{"j3", "p-0", "l3"})
	b2 := nextBatch(t, sub)
	if len(b2) != 1 || b2[0].ID != "j3" {
		t.Fatalf("b2 = %+v, want j3", b2)
	}
	select {
	case id := <-unsubCh:
		if id != sub1.id {
			t.Fatalf("unsubscribed %d, want sub1 %d", id, sub1.id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for delayed UNSUBSCRIBE(sub1)")
	}

	// Drain sub2 down to 0 credits before switching -> Switch 2 MUST unsubscribe sub2 immediately
	// without placing it into draining!
	pushCmdCh <- pushJobsBody(sub2.id, [3]string{"j4", "p-1", "l4"}, [3]string{"j5", "p-1", "l5"})
	if b3 := nextBatch(t, sub); len(b3) != 2 {
		t.Fatalf("b3 = %+v, want 2 jobs", b3)
	}
	if err := sub.UpdatePreferences(ctx, []string{"p-2"}, nil); err != nil {
		t.Fatal(err)
	}
	sub3 := <-subCh
	if sub3.credits != 0 {
		t.Fatalf("sub3 initial credits = %d, want 0", sub3.credits)
	}
	select {
	case id := <-unsubCh:
		if id != sub2.id {
			t.Fatalf("immediate unsub got %d, want sub2 %d", id, sub2.id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected immediate UNSUBSCRIBE(sub2) when credits == 0")
	}
	sub.mu.Lock()
	drainingCount := len(sub.draining)
	sub.mu.Unlock()
	if drainingCount != 0 {
		t.Fatalf("draining count = %d, want 0 after switching away from 0-credit active sub", drainingCount)
	}

	// Close unsubscribes active sub3 and leaves router clean.
	if err := sub.Close(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case id := <-unsubCh:
		if id != sub3.id {
			t.Fatalf("close unsubscribed %d, want sub3 %d", id, sub3.id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for UNSUBSCRIBE(sub3) on Close")
	}
	_ = client.exec.(*NativeExecutor).Close()
	server.wait(t)
}

func TestPushSwitchEarlyServerCloseTransfersCreditsWithoutClosingOuter(t *testing.T) {
	subCh := make(chan uint64, 4)
	creditCh := make(chan [2]uint64, 4)
	unsubCh := make(chan uint64, 4)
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
					id, credits, err := decodePushCreditMeta(frame.body)
					if err != nil {
						return err
					}
					creditCh <- [2]uint64{id, uint64(credits)}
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
	ctx := context.Background()
	sub, err := client.OpenPushSubscription(ctx, PushSubscriptionOptions{
		Claim: ClaimDueOptions{
			Type: "jobs", Worker: "w", PartitionKey: "ANY", IncludeAttributes: Bool(false),
			PreferPartitions: []string{"p-0"},
		},
		InitialCredits: 5,
		MaxBatch:       3,
	})
	if err != nil {
		t.Fatal(err)
	}
	sub1 := <-subCh

	if err := sub.UpdatePreferences(ctx, []string{"p-1"}, nil); err != nil {
		t.Fatal(err)
	}
	sub2 := <-subCh

	// Deliver 2 of 5 credits on draining sub1, then server closes sub1 early!
	pushCmdCh <- pushJobsBody(sub1, [3]string{"a", "p-0", "l1"}, [3]string{"b", "p-0", "l2"})
	pushCmdCh <- pushTerminatedBody(sub1, nativeStatusError, "REROUTE partition moved")

	// First batch from sub1 arrives normally.
	b1 := nextBatch(t, sub)
	if len(b1) != 2 {
		t.Fatalf("b1 = %+v, want 2 jobs", b1)
	}

	// Remaining 3 credits MUST be transferred asynchronously onto active sub2!
	select {
	case transfer := <-creditCh:
		if transfer[0] != sub2 || transfer[1] != 3 {
			t.Fatalf("credit transfer = %v, want [sub2=%d, 3]", transfer, sub2)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for credit transfer after early CLOSED on draining sub")
	}

	// Outer subscription MUST still be open and draining slot freed!
	if sub.isEnded() {
		t.Fatal("early server CLOSED on draining sub closed outer FlowPushSubscription")
	}
	sub.mu.Lock()
	drainingLen := len(sub.draining)
	sub.mu.Unlock()
	if drainingLen != 0 {
		t.Fatalf("draining len = %d after early CLOSED, want 0", drainingLen)
	}

	// sub1 MUST NOT be unsubscribed since server already closed it.
	select {
	case id := <-unsubCh:
		t.Fatalf("unexpected UNSUBSCRIBE(%d) for already server-closed sub", id)
	case <-time.After(40 * time.Millisecond):
	}

	// Server delivers the 3 transferred jobs on sub2!
	pushCmdCh <- pushJobsBody(sub2, [3]string{"c", "p-1", "l3"}, [3]string{"d", "p-1", "l4"}, [3]string{"e", "p-1", "l5"})
	b2 := nextBatch(t, sub)
	if len(b2) != 3 {
		t.Fatalf("b2 = %+v, want 3 jobs on sub2", b2)
	}

	if err := sub.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if id := <-unsubCh; id != sub2 {
		t.Fatalf("Close unsubscribed %d, want sub2 %d", id, sub2)
	}
	_ = client.exec.(*NativeExecutor).Close()
	server.wait(t)
}

func newUnitPushSub(initialCredits int) (*FlowPushSubscription, *pushSubState) {
	bgCtx, bgCancel := context.WithCancel(context.Background())
	sub1 := &pushSubState{id: 1, credits: initialCredits, active: true}
	return &FlowPushSubscription{
		id:          1,
		maxBatch:    10,
		maxDraining: 16,
		active:      sub1,
		byID:        map[uint64]*pushSubState{1: sub1},
		draining:    make(map[uint64]*pushSubState),
		ready:       make(chan struct{}, 1),
		done:        make(chan struct{}),
		bgCtx:       bgCtx,
		bgCancel:    bgCancel,
	}, sub1
}

// swapToNewActiveForTest simulates the atomic swap step of rotateLocked cleanly.
func swapToNewActiveForTest(s *FlowPushSubscription, newID uint64) *pushSubState {
	newSub := &pushSubState{id: newID, credits: 0, active: true}
	s.mu.Lock()
	old := s.active
	if old != nil {
		old.active = false
		s.draining[old.id] = old
	}
	s.byID[newID] = newSub
	s.active = newSub
	s.id = newID
	s.mu.Unlock()
	return newSub
}

func TestPushSwitchInFlightGrantConservation(t *testing.T) {
	t.Run("DeliveryBeforeGrantOKTakesCreditsNegativeAndConserves", func(t *testing.T) {
		s, sub1 := newUnitPushSub(0)
		defer s.bgCancel()

		grantStarted := make(chan struct{})
		releaseGrant := make(chan struct{})
		unsubCh := make(chan uint64, 4)

		s.sendGrantFn = func(_ context.Context, subID uint64, credits uint32) error {
			if subID != 1 || credits != 2 {
				return fmt.Errorf("unexpected grant (%d, %d)", subID, credits)
			}
			close(grantStarted)
			<-releaseGrant
			return nil
		}
		s.unsubscribeFn = func(_ context.Context, subID uint64) error {
			unsubCh <- subID
			return nil
		}

		grantDone := make(chan error, 1)
		go func() {
			grantDone <- s.GrantCredits(context.Background(), 2)
		}()
		<-grantStarted

		// Switch active while grant on sub1 is still in flight.
		swapToNewActiveForTest(s, 2)

		// Server delivers 2 jobs on sub1 BEFORE sendGrant returns!
		if err := s.deliver(1, []ClaimedItem{{ID: "a", LeaseToken: "l1", FencingToken: 1}, {ID: "b", LeaseToken: "l2", FencingToken: 2}}); err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		gotCredits := sub1.credits
		gotInFlight := sub1.inFlightGrants
		s.mu.Unlock()
		if gotCredits != -2 || gotInFlight != 1 {
			t.Fatalf("mid-grant sub1 = (credits=%d, inFlight=%d), want (-2, 1)", gotCredits, gotInFlight)
		}
		// MUST NOT unsubscribe while inFlightGrants > 0.
		select {
		case id := <-unsubCh:
			t.Fatalf("prematurely unsubscribed %d while grant still in flight", id)
		case <-time.After(30 * time.Millisecond):
		}

		// Now sendGrant returns OK -> credits goes -2 + 2 = 0 -> triggers UNSUBSCRIBE(1).
		close(releaseGrant)
		if err := <-grantDone; err != nil {
			t.Fatalf("GrantCredits = %v, want nil", err)
		}
		select {
		case id := <-unsubCh:
			if id != 1 {
				t.Fatalf("unsubscribed %d, want 1", id)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for UNSUBSCRIBE(1) after in-flight grant finished")
		}
	})

	t.Run("EarlyClosedDuringInFlightGrantPartialDelivery", func(t *testing.T) {
		s, _ := newUnitPushSub(1)
		defer s.bgCancel()

		grantStarted := make(chan struct{})
		releaseGrant := make(chan struct{})
		var grantsMu sync.Mutex
		var grants [][2]uint64

		s.sendGrantFn = func(_ context.Context, subID uint64, credits uint32) error {
			grantsMu.Lock()
			grants = append(grants, [2]uint64{subID, uint64(credits)})
			grantsMu.Unlock()
			if subID == 1 {
				close(grantStarted)
				<-releaseGrant
			}
			return nil
		}

		grantDone := make(chan error, 1)
		go func() {
			grantDone <- s.GrantCredits(context.Background(), 3)
		}()
		<-grantStarted

		swapToNewActiveForTest(s, 2)
		// Deliver 2 jobs on sub1 (1 initial - 2 delivered = -1), then server closes sub1.
		if err := s.deliver(1, []ClaimedItem{{ID: "a", LeaseToken: "l1", FencingToken: 1}, {ID: "b", LeaseToken: "l2", FencingToken: 2}}); err != nil {
			t.Fatal(err)
		}
		s.endFromServer(1, errors.New("server closed draining sub"))
		if s.isEnded() {
			t.Fatal("outer subscription closed when draining sub ended")
		}

		// Release in-flight grant(1, 3): credits = -1 + 3 = 2 -> transfers EXACTLY 2 to sub2!
		close(releaseGrant)
		if err := <-grantDone; err != nil {
			t.Fatalf("GrantCredits = %v, want nil", err)
		}
		s.waitBackgroundTasks(context.Background())

		grantsMu.Lock()
		got := append([][2]uint64(nil), grants...)
		grantsMu.Unlock()
		want := [][2]uint64{{1, 3}, {2, 2}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("grants = %v, want %v (1 initial + 3 granted - 2 delivered = 2 transferred)", got, want)
		}
	})

	t.Run("EarlyClosedDuringInFlightGrantAllDeliveredNoDoubling", func(t *testing.T) {
		s, _ := newUnitPushSub(0)
		defer s.bgCancel()

		grantStarted := make(chan struct{})
		releaseGrant := make(chan struct{})
		var grantsMu sync.Mutex
		var grants [][2]uint64

		s.sendGrantFn = func(_ context.Context, subID uint64, credits uint32) error {
			grantsMu.Lock()
			grants = append(grants, [2]uint64{subID, uint64(credits)})
			grantsMu.Unlock()
			if subID == 1 {
				close(grantStarted)
				<-releaseGrant
			}
			return nil
		}

		grantDone := make(chan error, 1)
		go func() {
			grantDone <- s.GrantCredits(context.Background(), 2)
		}()
		<-grantStarted

		swapToNewActiveForTest(s, 2)
		// All 2 jobs delivered on sub1 BEFORE CLOSED -> credits = -2.
		if err := s.deliver(1, []ClaimedItem{{ID: "a", LeaseToken: "l1", FencingToken: 1}, {ID: "b", LeaseToken: "l2", FencingToken: 2}}); err != nil {
			t.Fatal(err)
		}
		s.endFromServer(1, errors.New("server closed draining sub"))
		close(releaseGrant)
		if err := <-grantDone; err != nil {
			t.Fatalf("GrantCredits = %v, want nil", err)
		}
		s.waitBackgroundTasks(context.Background())

		grantsMu.Lock()
		got := append([][2]uint64(nil), grants...)
		grantsMu.Unlock()
		want := [][2]uint64{{1, 2}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("grants = %v, want %v (no credit doubling)", got, want)
		}
	})

	t.Run("ServerRefusesInFlightGrantOnClosedOldIDRetriesOnActive", func(t *testing.T) {
		s, _ := newUnitPushSub(0)
		defer s.bgCancel()

		grantStarted := make(chan struct{})
		releaseGrant := make(chan struct{})
		var grantsMu sync.Mutex
		var grants [][2]uint64

		s.sendGrantFn = func(_ context.Context, subID uint64, credits uint32) error {
			grantsMu.Lock()
			grants = append(grants, [2]uint64{subID, uint64(credits)})
			grantsMu.Unlock()
			if subID == 1 {
				close(grantStarted)
				<-releaseGrant
				return NativeError{Status: nativeStatusError, Value: "ERR unknown flow push subscription_id"}
			}
			return nil
		}
		s.unsubscribeFn = func(_ context.Context, _ uint64) error { return nil }

		grantDone := make(chan error, 1)
		go func() {
			grantDone <- s.GrantCredits(context.Background(), 4)
		}()
		<-grantStarted

		swapToNewActiveForTest(s, 2)
		close(releaseGrant)
		if err := <-grantDone; err != nil {
			t.Fatalf("GrantCredits = %v, want nil after retrying on active sub2", err)
		}
		s.waitBackgroundTasks(context.Background())

		grantsMu.Lock()
		got := append([][2]uint64(nil), grants...)
		grantsMu.Unlock()
		want := [][2]uint64{{1, 4}, {2, 4}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("grants = %v, want %v", got, want)
		}
	})

	t.Run("ContextCancelOrConnectionDropDoesNotRetryOnActive", func(t *testing.T) {
		for _, injected := range []error{context.Canceled, ErrFlowPushConnectionLost} {
			s, sub1 := newUnitPushSub(0)
			defer s.bgCancel()

			grantStarted := make(chan struct{})
			releaseGrant := make(chan struct{})
			unsubCh := make(chan uint64, 2)
			var callCount atomic.Int32

			s.sendGrantFn = func(_ context.Context, subID uint64, _ uint32) error {
				callCount.Add(1)
				if subID == 1 {
					close(grantStarted)
					<-releaseGrant
					return injected
				}
				return nil
			}
			s.unsubscribeFn = func(_ context.Context, subID uint64) error {
				unsubCh <- subID
				return nil
			}

			grantDone := make(chan error, 1)
			go func() {
				grantDone <- s.GrantCredits(context.Background(), 2)
			}()
			<-grantStarted
			swapToNewActiveForTest(s, 2)
			close(releaseGrant)

			err := <-grantDone
			if !errors.Is(err, injected) {
				t.Fatalf("GrantCredits = %v, want %v", err, injected)
			}
			if callCount.Load() != 1 {
				t.Fatalf("sendGrant called %d times, want 1 (must not retry on %v)", callCount.Load(), injected)
			}
			if id := <-unsubCh; id != 1 {
				t.Fatalf("expected cleanup UNSUBSCRIBE(1), got %d", id)
			}
			s.mu.Lock()
			if sub1.inFlightGrants != 0 || sub1.credits != 0 {
				t.Fatalf("sub1 left inconsistent: %+v", sub1)
			}
			s.mu.Unlock()
		}
	})
}
