package ferricstore

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"testing"
	"time"
)

var pushHello = map[string]uint16{"flow_push_batch_v1": nativeOpFlowPushBatch}

func pushTestOptions() PushSubscriptionOptions {
	return PushSubscriptionOptions{
		Claim:          ClaimDueOptions{Type: "jobs", Worker: "w", LeaseMS: 5000, IncludeAttributes: Bool(false)},
		InitialCredits: 4,
		MaxBatch:       2,
	}
}

// readSubscribe checks a FLOW.PUSH.SUBSCRIBE frame and returns its id.
func readSubscribe(reader *bufio.Reader, wantCredits, wantBatch uint32) (nativeFrame, uint64, error) {
	frame, err := readNativeRequestFrame(reader)
	if err != nil {
		return frame, 0, err
	}
	if frame.opcode != nativeOpFlowPushSubscribe || frame.flags != nativeFlagCustomPayload {
		return frame, 0, fmt.Errorf("request opcode %#x flags %#x, want FLOW.PUSH.SUBSCRIBE", frame.opcode, frame.flags)
	}
	body := frame.body
	if len(body) < 17 || body[0] != nativeCompactFlowPushSubscribeRequest {
		return frame, 0, fmt.Errorf("subscribe body %x is malformed", body)
	}
	id := binary.BigEndian.Uint64(body[1:9])
	credits := binary.BigEndian.Uint32(body[9:13])
	batch := binary.BigEndian.Uint32(body[13:17])
	if id == 0 || credits != wantCredits || batch != wantBatch {
		return frame, 0, fmt.Errorf("subscribe id %d credits %d batch %d", id, credits, batch)
	}
	wantClaim, err := nativeFlowClaimDuePayload{
		flowType: "jobs", worker: "w", leaseMS: 5000, limit: int64(wantBatch), blockMS: -1,
		reclaimExpired: nativeFlowClaimDefaultReclaimExpired, reclaimRatio: nativeFlowClaimDefaultReclaimRatio,
		priority: math.MinInt64, returnMode: 1,
	}.encodeNativeCustomPayload(1 << 20)
	if err != nil {
		return frame, 0, err
	}
	if !bytes.Equal(body[17:], wantClaim) {
		return frame, 0, fmt.Errorf("subscribe claim %x, want %x", body[17:], wantClaim)
	}
	return frame, id, nil
}

func writeOK(writer *bufio.Writer, frame nativeFrame) error {
	return writeNativeTestResponse(writer, frame, nativeStatusOK, []byte("OK"))
}

func nextBatch(t *testing.T, subscription *FlowPushSubscription) []ClaimedItem {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	batch, err := subscription.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return batch
}

func TestPushSubscriptionDeliversBatchesAndGrantsCreditsWithoutReplies(t *testing.T) {
	credited := make(chan error, 1)
	server := startScriptedNativeServer(t, nativeHelloAdvertising(pushHello),
		func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
			frame, id, err := readSubscribe(reader, 4, 2)
			if err != nil {
				return err
			}
			if err := writeOK(writer, frame); err != nil {
				return err
			}
			if err := writePushTestFrame(writer, pushJobsBody(id, [3]string{"a", "p", "l1"}, [3]string{"b", "", "l2"})); err != nil {
				return err
			}
			credit, err := readNativeRequestFrame(reader)
			if err != nil {
				return err
			}
			want := []byte{nativeCompactFlowPushCreditRequest}
			want = binary.BigEndian.AppendUint64(want, id)
			want = binary.BigEndian.AppendUint32(want, 3)
			if credit.opcode != nativeOpFlowPushCredit ||
				credit.flags != nativeFlagCustomPayload|nativeFlagNoReply ||
				!bytes.Equal(credit.body, want) {
				credited <- fmt.Errorf("credit opcode %#x flags %#x body %x", credit.opcode, credit.flags, credit.body)
			} else {
				credited <- nil
			}
			if err := writePushTestFrame(writer, pushJobsBody(id, [3]string{"c", "p", "l3"})); err != nil {
				return err
			}
			return writePushTestFrame(writer, pushTerminatedBody(id, 5, "REROUTE leader moved"))
		})
	client := newScriptedClient(t, server.addr)

	subscription, err := client.OpenPushSubscription(context.Background(), pushTestOptions())
	if err != nil {
		t.Fatal(err)
	}
	first := nextBatch(t, subscription)
	if len(first) != 2 || first[0].ID != "a" || first[0].PartitionKey != "p" || first[1].ID != "b" || first[1].LeaseToken != "l2" {
		t.Fatalf("first batch = %+v", first)
	}
	if err := subscription.GrantCredits(context.Background(), 3); err != nil {
		t.Fatal(err)
	}
	if err := <-credited; err != nil {
		t.Fatal(err)
	}
	if second := nextBatch(t, subscription); len(second) != 1 || second[0].ID != "c" {
		t.Fatalf("second batch = %+v", second)
	}
	_, err = subscription.Next(context.Background())
	var native NativeError
	if !errors.As(err, &native) || native.Status != 5 || native.Error() != "REROUTE leader moved" {
		t.Fatalf("Next after termination = %v, want the server's REROUTE", err)
	}
	if err := subscription.GrantCredits(context.Background(), 1); err == nil {
		t.Fatal("GrantCredits on an ended subscription succeeded")
	}
	server.wait(t)
}

func TestPushSubscriptionReceivesBatchesSentBeforeTheSubscribeReply(t *testing.T) {
	server := startScriptedNativeServer(t, nativeHelloAdvertising(pushHello),
		func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
			frame, id, err := readSubscribe(reader, 4, 2)
			if err != nil {
				return err
			}
			if err := writePushTestFrame(writer, pushJobsBody(id, [3]string{"early", "", "l1"})); err != nil {
				return err
			}
			if err := writeOK(writer, frame); err != nil {
				return err
			}
			_, err = readNativeRequestFrame(reader)
			return ignoreClosed(err)
		})
	client := newScriptedClient(t, server.addr)

	subscription, err := client.OpenPushSubscription(context.Background(), pushTestOptions())
	if err != nil {
		t.Fatal(err)
	}
	if batch := nextBatch(t, subscription); len(batch) != 1 || batch[0].ID != "early" {
		t.Fatalf("batch = %+v, want the early batch", batch)
	}
	_ = client.exec.(*NativeExecutor).Close()
	server.wait(t)
}

func TestPushSubscriptionCloseUnsubscribesAndEndsNext(t *testing.T) {
	server := startScriptedNativeServer(t, nativeHelloAdvertising(pushHello),
		func(reader *bufio.Reader, writer *bufio.Writer, conn net.Conn) error {
			frame, id, err := readSubscribe(reader, 4, 2)
			if err != nil {
				return err
			}
			if err := writeOK(writer, frame); err != nil {
				return err
			}
			unsubscribe, err := readNativeRequestFrame(reader)
			if err != nil {
				return err
			}
			want := binary.BigEndian.AppendUint64([]byte{nativeCompactFlowPushUnsubscribeRequest}, id)
			if unsubscribe.opcode != nativeOpFlowPushUnsubscribe || !bytes.Equal(unsubscribe.body, want) {
				return fmt.Errorf("unsubscribe opcode %#x body %x", unsubscribe.opcode, unsubscribe.body)
			}
			if err := writeOK(writer, unsubscribe); err != nil {
				return err
			}
			// A batch already in flight is dropped, and the connection stays usable.
			if err := writePushTestFrame(writer, pushJobsBody(id, [3]string{"late", "", "l1"})); err != nil {
				return err
			}
			ping, err := readNativeRequestFrame(reader)
			if err != nil {
				return err
			}
			return writeNativeTestResponse(writer, ping, nativeStatusOK, []byte("PONG"))
		})
	client := newScriptedClient(t, server.addr)

	subscription, err := client.OpenPushSubscription(context.Background(), pushTestOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := subscription.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := subscription.Next(context.Background()); !errors.Is(err, ErrFlowPushClosed) {
		t.Fatalf("Next after Close = %v, want ErrFlowPushClosed", err)
	}
	if err := subscription.Close(context.Background()); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
	}
	if _, err := client.Ping(context.Background()); err != nil {
		t.Fatalf("connection unusable after a dropped batch: %v", err)
	}
	server.wait(t)
}

func TestPushSubscriptionEndsWhenItsConnectionCloses(t *testing.T) {
	server := startScriptedNativeServer(t, nativeHelloAdvertising(pushHello),
		func(reader *bufio.Reader, writer *bufio.Writer, conn net.Conn) error {
			frame, id, err := readSubscribe(reader, 4, 2)
			if err != nil {
				return err
			}
			if err := writeOK(writer, frame); err != nil {
				return err
			}
			if err := writePushTestFrame(writer, pushJobsBody(id, [3]string{"a", "", "l1"})); err != nil {
				return err
			}
			return conn.Close()
		})
	client := newScriptedClient(t, server.addr)

	subscription, err := client.OpenPushSubscription(context.Background(), pushTestOptions())
	if err != nil {
		t.Fatal(err)
	}
	server.wait(t)
	if batch := nextBatch(t, subscription); len(batch) != 1 {
		t.Fatalf("batch = %+v, want the batch received before the close", batch)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := subscription.Next(ctx); !errors.Is(err, ErrFlowPushConnectionLost) {
		t.Fatalf("Next after connection loss = %v, want ErrFlowPushConnectionLost", err)
	}
}

func TestPushSubscriptionNextHonorsContext(t *testing.T) {
	server := startScriptedNativeServer(t, nativeHelloAdvertising(pushHello),
		func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
			frame, _, err := readSubscribe(reader, 4, 2)
			if err != nil {
				return err
			}
			if err := writeOK(writer, frame); err != nil {
				return err
			}
			_, err = readNativeRequestFrame(reader)
			return ignoreClosed(err)
		})
	client := newScriptedClient(t, server.addr)
	subscription, err := client.OpenPushSubscription(context.Background(), pushTestOptions())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := subscription.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Next = %v, want the context deadline", err)
	}
	_ = client.exec.(*NativeExecutor).Close()
	server.wait(t)
}

func TestOpenPushSubscriptionNeedsTheAdvertisedCodec(t *testing.T) {
	done := make(chan struct{})
	server := startScriptedNativeServer(t, nativeHelloForTest(),
		func(reader *bufio.Reader, _ *bufio.Writer, conn net.Conn) error {
			<-done
			return expectNoFurtherFrames(reader, conn, 100*time.Millisecond)
		})
	client := newScriptedClient(t, server.addr)

	_, err := client.OpenPushSubscription(context.Background(), pushTestOptions())
	close(done)
	if !errors.Is(err, ErrFlowPushUnsupported) {
		t.Fatalf("err = %v, want ErrFlowPushUnsupported", err)
	}
	server.wait(t)
}

func TestOpenPushSubscriptionValidatesBeforeSending(t *testing.T) {
	client := NewClientWithExecutor(newNativeExecutor(defaultNativeOptions("127.0.0.1:1", false)))
	for name, mutate := range map[string]func(*PushSubscriptionOptions){
		"no type":           func(o *PushSubscriptionOptions) { o.Claim.Type = "" },
		"no worker":         func(o *PushSubscriptionOptions) { o.Claim.Worker = "" },
		"zero batch":        func(o *PushSubscriptionOptions) { o.MaxBatch = 0 },
		"batch too large":   func(o *PushSubscriptionOptions) { o.MaxBatch = 10_001 },
		"negative credits":  func(o *PushSubscriptionOptions) { o.InitialCredits = -1 },
		"too many credits":  func(o *PushSubscriptionOptions) { o.InitialCredits = 100_001 },
		"limit":             func(o *PushSubscriptionOptions) { o.Claim.Limit = 5 },
		"block":             func(o *PushSubscriptionOptions) { o.Claim.BlockMS = Int64(10) },
		"several states":    func(o *PushSubscriptionOptions) { o.Claim.States = []string{"a", "b"} },
		"now":               func(o *PushSubscriptionOptions) { o.Claim.NowMS = 5 },
		"payload":           func(o *PushSubscriptionOptions) { o.Claim.Payload = Bool(true) },
		"values":            func(o *PushSubscriptionOptions) { o.Claim.Values = []string{"v"} },
		"fork arm":          func(o *PushSubscriptionOptions) { o.Claim.ForkGroup, o.Claim.ForkArm = "g", "a" },
		"payload max bytes": func(o *PushSubscriptionOptions) { o.Claim.PayloadMaxBytes = Int64(10) },
	} {
		t.Run(name, func(t *testing.T) {
			opt := pushTestOptions()
			mutate(&opt)
			if _, err := client.OpenPushSubscription(context.Background(), opt); err == nil || errors.Is(err, ErrFlowPushUnsupported) {
				t.Fatalf("err = %v, want a validation error", err)
			}
		})
	}
}

func TestPushSubscriptionGrantCreditsValidatesTheCount(t *testing.T) {
	subscription := &FlowPushSubscription{}
	for _, credits := range []int{-1, math.MaxUint32 + 1} {
		if err := subscription.GrantCredits(context.Background(), credits); err == nil {
			t.Fatalf("GrantCredits(%d) succeeded", credits)
		}
	}
}

func ignoreClosed(err error) error {
	if err == nil || errors.Is(err, net.ErrClosed) || isEOF(err) {
		return nil
	}
	return err
}

func isEOF(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}
