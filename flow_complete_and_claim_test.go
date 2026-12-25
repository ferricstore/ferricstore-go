package ferricstore

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"strings"
	"testing"
	"time"
)

var completeAndClaimHello = map[string]uint16{"flow_complete_and_claim_v1": nativeOpFlowCompleteAndClaim}

func completeAndClaimTestItems() []ClaimedItem {
	return []ClaimedItem{
		{ID: "a", PartitionKey: "p", LeaseToken: "l1", FencingToken: 1},
		{ID: "b", PartitionKey: "p", LeaseToken: "l2", FencingToken: 2},
	}
}

func completeAndClaimTestOptions() CompleteAndClaimOptions {
	return CompleteAndClaimOptions{
		Complete: CompleteManyOptions{PartitionKey: "p", Items: completeAndClaimTestItems(), NowMS: 1000},
		Claim: ClaimDueOptions{
			Type: "jobs", Worker: "w", LeaseMS: 5000, Limit: 2, IncludeAttributes: Bool(false),
		},
	}
}

// fusedReply builds a 0x8A reply from its complete and claim sections.
func fusedReply(complete, claim []byte) []byte {
	return append(append([]byte{nativeCompactFlowCompleteAndClaim}, complete...), claim...)
}

func allOKSection(count uint32) []byte {
	var buf bytes.Buffer
	buf.WriteByte(0)
	writeCompactU32(&buf, count)
	return buf.Bytes()
}

func claimedSection(jobs ...[3]string) []byte {
	var buf bytes.Buffer
	buf.WriteByte(0)
	writeCompactU32(&buf, uint32(len(jobs)))
	for index, job := range jobs {
		writePipelineClaimForTest(&buf, job[0], job[1], job[2], int64(index+3))
	}
	return buf.Bytes()
}

func readFusedRequest(reader *bufio.Reader) (nativeFrame, error) {
	frame, err := readNativeRequestFrame(reader)
	if err != nil {
		return frame, err
	}
	if frame.opcode != nativeOpFlowCompleteAndClaim || frame.flags != nativeFlagCustomPayload {
		return frame, fmt.Errorf("request opcode %#x flags %#x, want FLOW.COMPLETE_AND_CLAIM", frame.opcode, frame.flags)
	}
	return frame, nil
}

func runFusedReply(t *testing.T, reply []byte) (CompleteAndClaimResult, error) {
	t.Helper()
	server := startScriptedNativeServer(t, nativeHelloAdvertising(completeAndClaimHello),
		func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
			frame, err := readFusedRequest(reader)
			if err != nil {
				return err
			}
			return writeNativeCompactTestResponse(writer, frame, nativeStatusOK, reply)
		})
	client := newScriptedClient(t, server.addr)
	result, err := client.CompleteAndClaim(context.Background(), completeAndClaimTestOptions())
	server.wait(t)
	return result, err
}

func TestCompleteAndClaimSendsOneFusedRequestWhenAdvertised(t *testing.T) {
	const limit = 1 << 20
	wantComplete, err := nativeFlowCompleteManyPayload{
		partition: "p", now: 1000, typedItems: completeAndClaimTestItems(),
	}.encodeNativeCustomPayload(limit)
	if err != nil {
		t.Fatal(err)
	}
	wantClaim, err := nativeFlowClaimDuePayload{
		flowType: "jobs", worker: "w", leaseMS: 5000, limit: 2, blockMS: -1,
		reclaimExpired: nativeFlowClaimDefaultReclaimExpired, reclaimRatio: nativeFlowClaimDefaultReclaimRatio,
		priority: math.MinInt64, returnMode: 1,
	}.encodeNativeCustomPayload(limit)
	if err != nil {
		t.Fatal(err)
	}
	want := append(append([]byte{nativeCompactFlowCompleteAndClaimRequest}, wantComplete...), wantClaim...)

	server := startScriptedNativeServer(t, nativeHelloAdvertising(completeAndClaimHello),
		func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
			frame, err := readFusedRequest(reader)
			if err != nil {
				return err
			}
			if !bytes.Equal(frame.body, want) {
				return fmt.Errorf("fused body = %x, want %x", frame.body, want)
			}
			reply := fusedReply(allOKSection(2), claimedSection([3]string{"c", "p", "l3"}))
			return writeNativeCompactTestResponse(writer, frame, nativeStatusOK, reply)
		})
	client := newScriptedClient(t, server.addr)

	result, err := client.CompleteAndClaim(context.Background(), completeAndClaimTestOptions())
	if err != nil {
		t.Fatal(err)
	}
	server.wait(t)
	if result.Completed != 2 || result.CompleteErr != nil || result.ClaimErr != nil {
		t.Fatalf("result = %+v, want 2 completed and no side errors", result)
	}
	if len(result.Claimed) != 1 {
		t.Fatalf("claimed = %+v, want one job", result.Claimed)
	}
	job := result.Claimed[0]
	if job.ID != "c" || job.PartitionKey != "p" || job.LeaseToken != "l3" || job.FencingToken != 3 {
		t.Fatalf("claimed job = %+v", job)
	}
}

func TestCompleteAndClaimWithNoCompletionsIsAPureFusedClaim(t *testing.T) {
	server := startScriptedNativeServer(t, nativeHelloAdvertising(completeAndClaimHello),
		func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
			frame, err := readFusedRequest(reader)
			if err != nil {
				return err
			}
			reply := fusedReply(allOKSection(0), claimedSection([3]string{"c", "", "l3"}))
			return writeNativeCompactTestResponse(writer, frame, nativeStatusOK, reply)
		})
	client := newScriptedClient(t, server.addr)
	opt := completeAndClaimTestOptions()
	opt.Complete = CompleteManyOptions{}

	result, err := client.CompleteAndClaim(context.Background(), opt)
	if err != nil {
		t.Fatal(err)
	}
	server.wait(t)
	if result.Completed != 0 || len(result.Claimed) != 1 {
		t.Fatalf("result = %+v, want a pure claim of one job", result)
	}
}

func TestCompleteAndClaimFallsBackBeforeSendingWhenNotAdvertised(t *testing.T) {
	done := make(chan struct{})
	server := startScriptedNativeServer(t, nativeHelloForTest(),
		func(reader *bufio.Reader, writer *bufio.Writer, conn net.Conn) error {
			complete, err := readNativeRequestFrame(reader)
			if err != nil {
				return err
			}
			if complete.opcode != nativeOpFlowCompleteMany {
				return fmt.Errorf("first request opcode %#x, want FLOW.COMPLETE_MANY", complete.opcode)
			}
			var ok bytes.Buffer
			ok.WriteByte(nativeCompactOKList)
			writeCompactU32(&ok, 2)
			if err := writeNativeCompactTestResponse(writer, complete, nativeStatusOK, ok.Bytes()); err != nil {
				return err
			}
			claim, err := readNativeRequestFrame(reader)
			if err != nil {
				return err
			}
			if claim.opcode != nativeOpFlowClaimDue {
				return fmt.Errorf("second request opcode %#x, want FLOW.CLAIM_DUE", claim.opcode)
			}
			var jobs bytes.Buffer
			jobs.WriteByte(nativeCompactFlowClaimJobs)
			writeCompactU32(&jobs, 1)
			writePipelineClaimForTest(&jobs, "c", "p", "l3", 3)
			if err := writeNativeCompactTestResponse(writer, claim, nativeStatusOK, jobs.Bytes()); err != nil {
				return err
			}
			<-done
			return expectNoFurtherFrames(reader, conn, 100*time.Millisecond)
		})
	client := newScriptedClient(t, server.addr)

	result, err := client.CompleteAndClaim(context.Background(), completeAndClaimTestOptions())
	close(done)
	if err != nil {
		t.Fatal(err)
	}
	server.wait(t)
	if result.Completed != 2 || len(result.Claimed) != 1 || result.Claimed[0].ID != "c" {
		t.Fatalf("result = %+v, want 2 completed and job c", result)
	}
}

func TestCompleteAndClaimNoFallbackRefusesBeforeSending(t *testing.T) {
	done := make(chan struct{})
	server := startScriptedNativeServer(t, nativeHelloForTest(),
		func(reader *bufio.Reader, _ *bufio.Writer, conn net.Conn) error {
			<-done
			return expectNoFurtherFrames(reader, conn, 100*time.Millisecond)
		})
	client := newScriptedClient(t, server.addr)
	opt := completeAndClaimTestOptions()
	opt.NoFallback = true

	_, err := client.CompleteAndClaim(context.Background(), opt)
	close(done)
	if !errors.Is(err, ErrFlowCompleteAndClaimUnsupported) {
		t.Fatalf("err = %v, want ErrFlowCompleteAndClaimUnsupported", err)
	}
	server.wait(t)
}

func TestCompleteAndClaimNoFallbackRefusesOptionsTheFusedRequestCannotCarry(t *testing.T) {
	client := NewClientWithExecutor(newNativeExecutor(defaultNativeOptions("127.0.0.1:1", false)))
	opt := completeAndClaimTestOptions()
	opt.NoFallback = true
	opt.Complete.Result = map[string]any{"ok": true}

	_, err := client.CompleteAndClaim(context.Background(), opt)
	if !errors.Is(err, ErrFlowCompleteAndClaimUnsupported) {
		t.Fatalf("err = %v, want ErrFlowCompleteAndClaimUnsupported", err)
	}
}

func TestCompleteAndClaimServerErrorIsNeverResent(t *testing.T) {
	done := make(chan struct{})
	server := startScriptedNativeServer(t, nativeHelloAdvertising(completeAndClaimHello),
		func(reader *bufio.Reader, writer *bufio.Writer, conn net.Conn) error {
			frame, err := readFusedRequest(reader)
			if err != nil {
				return err
			}
			reply := map[string]any{"message": "ERR FLOW.COMPLETE_AND_CLAIM is unsupported"}
			if err := writeNativeTestResponse(writer, frame, nativeStatusError, reply); err != nil {
				return err
			}
			<-done
			return expectNoFurtherFrames(reader, conn, 150*time.Millisecond)
		})
	client := newScriptedClient(t, server.addr)

	_, err := client.CompleteAndClaim(context.Background(), completeAndClaimTestOptions())
	close(done)
	if err == nil || !strings.Contains(err.Error(), "unsupported") {
		t.Fatalf("err = %v, want the server's error", err)
	}
	server.wait(t)
}

func TestCompleteAndClaimKeepsClaimedJobsWhenCompletionFails(t *testing.T) {
	var complete bytes.Buffer
	writeCompactSideError(&complete, 2, nativeStatusNoPerm, "NOPERM no complete")
	result, err := runFusedReply(t, fusedReply(complete.Bytes(), claimedSection([3]string{"c", "p", "l3"})))

	var native NativeError
	if !errors.As(result.CompleteErr, &native) || native.Status != nativeStatusNoPerm {
		t.Fatalf("CompleteErr = %v, want NOPERM NativeError", result.CompleteErr)
	}
	var joined NativeError
	if !errors.As(err, &joined) || joined.Status != nativeStatusNoPerm {
		t.Fatalf("err = %v, want it to carry CompleteErr", err)
	}
	if result.Completed != 0 || len(result.Claimed) != 1 || result.Claimed[0].ID != "c" {
		t.Fatalf("result = %+v, want the claimed job kept", result)
	}
}

func TestCompleteAndClaimReportsEachRejectedCompletion(t *testing.T) {
	var complete bytes.Buffer
	complete.WriteByte(1)
	writeCompactU32(&complete, 2)
	complete.WriteByte(0)
	complete.WriteByte(1)
	writeCompactBinary(&complete, []byte("lease mismatch"))
	result, err := runFusedReply(t, fusedReply(complete.Bytes(), claimedSection()))

	var items *CompleteItemsError
	if !errors.As(err, &items) {
		t.Fatalf("err = %v, want *CompleteItemsError", err)
	}
	if len(items.Failures) != 1 || items.Failures[0].Item.ID != "b" || items.Failures[0].Message != "lease mismatch" {
		t.Fatalf("failures = %+v, want item b rejected", items.Failures)
	}
	if result.Completed != 1 || len(result.Claimed) != 0 {
		t.Fatalf("result = %+v, want 1 completed", result)
	}
}

func TestCompleteAndClaimKeepsCompletionsWhenClaimFails(t *testing.T) {
	var claim bytes.Buffer
	writeCompactSideError(&claim, 1, nativeStatusBadRequest, "ERR bad claim")
	result, err := runFusedReply(t, fusedReply(allOKSection(2), claim.Bytes()))

	var native NativeError
	if !errors.As(result.ClaimErr, &native) || native.Status != nativeStatusBadRequest {
		t.Fatalf("ClaimErr = %v, want bad-request NativeError", result.ClaimErr)
	}
	var joined NativeError
	if !errors.As(err, &joined) || joined.Status != nativeStatusBadRequest || result.Completed != 2 || result.CompleteErr != nil {
		t.Fatalf("result = %+v, err = %v, want completions kept", result, err)
	}
}

func TestCompleteAndClaimRejectsMalformedReplies(t *testing.T) {
	for name, reply := range map[string][]byte{
		"unknown complete kind": fusedReply([]byte{9, 0, 0, 0, 0}, claimedSection()),
		"unknown claim kind":    fusedReply(allOKSection(2), []byte{9}),
		"trailing bytes":        append(fusedReply(allOKSection(2), claimedSection()), 0),
		"wrong ack count":       fusedReply(allOKSection(3), claimedSection()),
		"over the limit":        fusedReply(allOKSection(2), claimedSection([3]string{"a", "", "x"}, [3]string{"b", "", "y"}, [3]string{"c", "", "z"})),
	} {
		t.Run(name, func(t *testing.T) {
			result, err := runFusedReply(t, reply)
			if err == nil {
				t.Fatalf("result = %+v, want a decode error", result)
			}
		})
	}
}

// The fused answer has room for a status and a message, not for the fields of a
// refusal, so the message has to say that the running limit is reached.
func TestCompleteAndClaimRecognisesAFullRunningLimit(t *testing.T) {
	message := "Governance credits exhausted for flow-running:mail/queued"
	claim := []byte{1, 0, byte(nativeStatusError), 0, 0, 0, byte(len(message))}
	reply, err := decodeNativeCompleteAndClaimReply(
		fusedReply(allOKSection(1), append(claim, message...)), nativeCompactClaimBase,
	)
	if err != nil {
		t.Fatal(err)
	}
	var refused *GovernanceError
	if !errors.As(reply.claimErr, &refused) || refused.Reason != GovernanceLimitExhausted {
		t.Fatalf("claim error = %#v", reply.claimErr)
	}
	if refused.Message != message {
		t.Fatalf("message = %q", refused.Message)
	}
}
