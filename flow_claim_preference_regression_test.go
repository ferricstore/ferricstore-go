package ferricstore

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"
)

type multiConnScriptedNativeServer struct {
	addr  string
	errCh chan error
}

// startMultiConnScriptedNativeServer accepts len(conns) sequential connections,
// completing HELLO with each entry's hello map before running its script.
func startMultiConnScriptedNativeServer(
	t *testing.T,
	conns []struct {
		hello  map[string]any
		script func(reader *bufio.Reader, writer *bufio.Writer, conn net.Conn) error
	},
) multiConnScriptedNativeServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	errCh := make(chan error, 1)
	go func() {
		for index, entry := range conns {
			conn, err := listener.Accept()
			if err != nil {
				errCh <- fmt.Errorf("accept connection %d: %w", index, err)
				return
			}
			err = func() error {
				defer func() { _ = conn.Close() }()
				reader := bufio.NewReader(conn)
				writer := bufio.NewWriter(conn)
				frame, err := readNativeRequestFrame(reader)
				if err != nil {
					return fmt.Errorf("conn %d handshake read: %w", index, err)
				}
				if frame.opcode == nativeOpOptions {
					if err := writeNativeTestResponse(writer, frame, nativeStatusOK, map[string]any{}); err != nil {
						return err
					}
					if frame, err = readNativeRequestFrame(reader); err != nil {
						return err
					}
				}
				if frame.opcode != nativeOpHello {
					return fmt.Errorf("conn %d: %w", index, errUnexpectedFrame(frame))
				}
				if err := writeNativeTestResponse(writer, frame, nativeStatusOK, entry.hello); err != nil {
					return err
				}
				return entry.script(reader, writer, conn)
			}()
			if err != nil {
				errCh <- fmt.Errorf("conn %d: %w", index, err)
				return
			}
		}
		errCh <- nil
	}()
	return multiConnScriptedNativeServer{addr: listener.Addr().String(), errCh: errCh}
}

func (s multiConnScriptedNativeServer) wait(t *testing.T) {
	t.Helper()
	select {
	case err := <-s.errCh:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("multi-conn scripted native server did not finish")
	}
}

func retryableBusyReply() map[string]any {
	return map[string]any{
		"message":        "BUSY",
		"retryable":      true,
		"safe_to_retry":  true,
		"retry_after_ms": int64(1),
	}
}

func TestNativeCloseConnResetsNegotiatedCapabilities(t *testing.T) {
	done := make(chan struct{})
	server := startScriptedNativeServer(t, preferenceHello(completeAndClaimHello, true),
		func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
			frame, err := readNativeRequestFrame(reader)
			if err != nil {
				return err
			}
			if err := writeNativeTestResponse(writer, frame, nativeStatusOK, "PONG"); err != nil {
				return err
			}
			<-done
			return nil
		})
	exec := NewNativeExecutor(server.addr, WithNativeReconnect(0), WithNativeTimeout(2*time.Second))
	defer func() { _ = exec.Close() }()
	client := NewClientWithExecutor(exec)

	if _, err := client.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}
	exec.mu.Lock()
	hadPref := exec.claimPreference
	hadCodecs := exec.responseCodecs.negotiated
	_ = exec.closeConnLocked()
	afterPref := exec.claimPreference
	afterCodecs := exec.responseCodecs.negotiated
	afterByOpcode := exec.responseCodecs.byOpcode
	exec.mu.Unlock()
	close(done)
	server.wait(t)

	if !hadPref || !hadCodecs {
		t.Fatalf("before disconnect: claimPreference=%v negotiated=%v, want true/true", hadPref, hadCodecs)
	}
	if afterPref || afterCodecs || len(afterByOpcode) != 0 {
		t.Fatalf("after closeConnLocked: claimPreference=%v negotiated=%v codecs=%v, want cleared", afterPref, afterCodecs, afterByOpcode)
	}
}

func TestClaimJobsReconnectCapabilityFailoverFallsBackToTypedMap(t *testing.T) {
	server := startMultiConnScriptedNativeServer(t, []struct {
		hello  map[string]any
		script func(reader *bufio.Reader, writer *bufio.Writer, conn net.Conn) error
	}{
		{
			// Server 1 supports claim_preference: client sends compact 0x80 frame,
			// server responds retryable BUSY and closes connection to force failover.
			hello: preferenceHello(nil, true),
			script: func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
				frame, err := readNativeRequestFrame(reader)
				if err != nil {
					return err
				}
				if frame.opcode != nativeOpFlowClaimDue || frame.flags != nativeFlagCustomPayload ||
					!bytes.HasSuffix(frame.body, compactPreference(7000)) {
					return fmt.Errorf("conn 0 got opcode %#x flags %#x body %x, want compact 0x80 claim", frame.opcode, frame.flags, frame.body)
				}
				return writeNativeTestResponse(writer, frame, nativeStatusBusy, retryableBusyReply())
			},
		},
		{
			// Server 2 is pre-0.2.12 (claim_preference: false): MUST receive typed-map,
			// never compact 0x80 bytes.
			hello: preferenceHello(nil, false),
			script: func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
				frame, err := readNativeRequestFrame(reader)
				if err != nil {
					return err
				}
				if err := requirePreferenceMap(frame); err != nil {
					return err
				}
				return writeNativeCompactTestResponse(writer, frame, nativeStatusOK, claimedJobReply())
			},
		},
	})

	exec := NewNativeExecutor(server.addr, WithNativeReconnect(1), WithNativeTimeout(2*time.Second))
	defer func() { _ = exec.Close() }()
	client := NewClientWithExecutor(exec)

	jobs, err := client.ClaimJobs(context.Background(), preferringClaim())
	server.wait(t)
	if err != nil || len(jobs) != 1 || jobs[0].ID != "c" {
		t.Fatalf("ClaimJobs after failover = (%+v, %v), want job c", jobs, err)
	}
}

func TestCompleteAndClaimReconnectCapabilityFailoverFallsBack(t *testing.T) {
	for _, noFallback := range []bool{false, true} {
		t.Run(fmt.Sprintf("NoFallback=%v", noFallback), func(t *testing.T) {
			done := make(chan struct{})
			server := startMultiConnScriptedNativeServer(t, []struct {
				hello  map[string]any
				script func(reader *bufio.Reader, writer *bufio.Writer, conn net.Conn) error
			}{
				{
					hello: preferenceHello(completeAndClaimHello, true),
					script: func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
						frame, err := readFusedRequest(reader)
						if err != nil {
							return err
						}
						if !bytes.HasSuffix(frame.body, compactPreference(7000)) {
							return fmt.Errorf("conn 0 fused body %x missing compact preference", frame.body)
						}
						return writeNativeTestResponse(writer, frame, nativeStatusBusy, retryableBusyReply())
					},
				},
				{
					hello: preferenceHello(completeAndClaimHello, false),
					script: func(reader *bufio.Reader, writer *bufio.Writer, conn net.Conn) error {
						if noFallback {
							<-done
							return expectNoFurtherFrames(reader, conn, 100*time.Millisecond)
						}
						complete, err := readNativeRequestFrame(reader)
						if err != nil {
							return err
						}
						if complete.opcode != nativeOpFlowCompleteMany {
							return fmt.Errorf("fallback first opcode %#x, want FLOW.COMPLETE_MANY", complete.opcode)
						}
						ok := append([]byte{nativeCompactOKList}, 0, 0, 0, 2)
						if err := writeNativeCompactTestResponse(writer, complete, nativeStatusOK, ok); err != nil {
							return err
						}
						claim, err := readNativeRequestFrame(reader)
						if err != nil {
							return err
						}
						if err := requirePreferenceMap(claim); err != nil {
							return err
						}
						return writeNativeCompactTestResponse(writer, claim, nativeStatusOK, claimedJobReply())
					},
				},
			})

			exec := NewNativeExecutor(server.addr, WithNativeReconnect(1), WithNativeTimeout(2*time.Second))
			defer func() { _ = exec.Close() }()
			client := NewClientWithExecutor(exec)

			opt := completeAndClaimTestOptions()
			opt.Claim = preferringClaim()
			opt.NoFallback = noFallback
			result, err := client.CompleteAndClaim(context.Background(), opt)
			close(done)
			server.wait(t)
			if noFallback {
				if !errors.Is(err, ErrFlowCompleteAndClaimUnsupported) {
					t.Fatalf("NoFallback after failover err = %v, want ErrFlowCompleteAndClaimUnsupported", err)
				}
				return
			}
			if err != nil || result.Completed != 2 || len(result.Claimed) != 1 || result.Claimed[0].ID != "c" {
				t.Fatalf("CompleteAndClaim after failover = (%+v, %v), want 2 completed and job c", result, err)
			}
		})
	}
}

func TestClaimPreferenceRejectsWindowAboveMaxAndAcceptsMax(t *testing.T) {
	ctx := context.Background()
	overMax := maxBlockingTimeoutMS + 1

	cases := []struct {
		name       string
		partitions []string
		dynamic    bool
		windowMS   int64
	}{
		{name: "with partitions over max", partitions: []string{"warm"}, windowMS: overMax},
		{name: "empty partitions over max", partitions: nil, windowMS: overMax},
		{name: "empty slice over max", partitions: []string{}, windowMS: overMax},
		{name: "dynamic func over max", dynamic: true, windowMS: overMax},
		{name: "empty partitions negative window", partitions: nil, windowMS: -1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exec := &fakeExecutor{value: []any{}}
			client := NewClientWithExecutor(exec)

			if !tc.dynamic {
				claim := preferringClaim()
				claim.PreferPartitions = tc.partitions
				claim.PreferWindowMS = tc.windowMS
				if _, err := client.ClaimDue(ctx, claim); err == nil || !strings.Contains(err.Error(), "prefer") {
					t.Fatalf("ClaimDue err = %v, want prefer window validation error", err)
				}
				if _, err := client.ClaimJobs(ctx, claim); err == nil || !strings.Contains(err.Error(), "prefer") {
					t.Fatalf("ClaimJobs err = %v, want prefer window validation error", err)
				}
				reclaim := ReclaimOptions{
					Type: "jobs", Worker: "w",
					PreferPartitions: tc.partitions, PreferWindowMS: tc.windowMS,
				}
				if _, err := client.Reclaim(ctx, reclaim); err == nil || !strings.Contains(err.Error(), "prefer") {
					t.Fatalf("Reclaim err = %v, want prefer window validation error", err)
				}
				if _, err := client.CompleteAndClaim(ctx, CompleteAndClaimOptions{Claim: claim}); err == nil || !strings.Contains(err.Error(), "prefer") {
					t.Fatalf("CompleteAndClaim err = %v, want prefer window validation error", err)
				}
				pushOpt := pushTestOptions()
				pushOpt.Claim.PartitionKey = "ANY"
				pushOpt.Claim.PreferPartitions = tc.partitions
				pushOpt.Claim.PreferWindowMS = tc.windowMS
				if _, err := client.OpenPushSubscription(ctx, pushOpt); err == nil || !strings.Contains(err.Error(), "prefer") {
					t.Fatalf("OpenPushSubscription err = %v, want prefer window validation error", err)
				}
			}

			workerOpt := WorkerOptions{PreferPartitions: tc.partitions, PreferWindowMS: tc.windowMS}
			if tc.dynamic {
				workerOpt.PreferPartitions = nil
				workerOpt.PreferPartitionsFunc = func() []string { return []string{"warm"} }
			}
			if _, err := NewQueueClient(client).Queue("jobs").Worker("w", ignoreJob, workerOpt).RunOnce(ctx); err == nil || !strings.Contains(err.Error(), "prefer") {
				t.Fatalf("QueueWorker err = %v, want prefer window validation error", err)
			}
			wf := NewWorkflowClient(client).Workflow("jobs", "one").State("one", func(context.Context, WorkflowContext) (Outcome, error) {
				return CompleteWith(nil), nil
			})
			if _, err := wf.Worker("w", nil, workerOpt).RunOnce(ctx); err == nil || !strings.Contains(err.Error(), "prefer") {
				t.Fatalf("WorkflowWorker err = %v, want prefer window validation error", err)
			}
			if len(exec.calls) != 0 {
				t.Fatalf("invalid preference reached transport: %#v", exec.calls)
			}
		})
	}

	// Exact server Preference::MAX_WINDOW_MS (0xFFFF_FFFF) must be accepted.
	exec := &fakeExecutor{value: []any{}}
	client := NewClientWithExecutor(exec)
	claim := preferringClaim()
	claim.PreferWindowMS = maxBlockingTimeoutMS
	if _, err := client.ClaimDue(ctx, claim); err != nil {
		t.Fatalf("ClaimDue at max window (%d) failed: %v", maxBlockingTimeoutMS, err)
	}
	want := []any{"PREFER_PARTITIONS", 2, "warm", "next", "PREFER_WINDOW_MS", maxBlockingTimeoutMS}
	if got := preferenceOf(exec.calls[0]); !reflect.DeepEqual(got, want) {
		t.Fatalf("preference at max window = %#v, want %#v", got, want)
	}
}

func TestNativeFlowQueryAllowsZeroPreferPartitionsButRejectsZeroPartitions(t *testing.T) {
	for name, opcode := range map[string]uint16{
		"FLOW.CLAIM_DUE": nativeOpFlowClaimDue,
		"FLOW.RECLAIM":   nativeOpFlowReclaim,
	} {
		t.Run(name, func(t *testing.T) {
			command, err := buildNativeCommand([]any{
				name, "jobs", "WORKER", "w", "LEASE_MS", int64(5000), "LIMIT", 1,
				"PARTITION", "ANY", "PREFER_PARTITIONS", 0, "PREFER_WINDOW_MS", int64(7000),
				"RETURN", "JOBS_COMPACT",
			})
			if err != nil {
				t.Fatalf("%s PREFER_PARTITIONS 0 failed: %v", name, err)
			}
			if command.opcode != opcode || command.flags != 0 {
				t.Fatalf("%s command = opcode %#x flags %#x, want %#x/0", name, command.opcode, command.flags, opcode)
			}
			payload, ok := command.payload.(map[string]any)
			if !ok {
				t.Fatalf("%s payload = %T, want map[string]any", name, command.payload)
			}
			if !reflect.DeepEqual(payload["prefer_partitions"], []string{}) || payload["prefer_window_ms"] != int64(7000) {
				t.Fatalf("%s payload = %#v, want empty prefer_partitions and prefer_window_ms=7000", name, payload)
			}
			if _, err := encodeNativeValue(payload); err != nil {
				t.Fatalf("%s encode payload: %v", name, err)
			}

			if _, err := buildNativeCommand([]any{
				name, "jobs", "WORKER", "w", "LEASE_MS", int64(5000), "LIMIT", 1,
				"PREFER_PARTITIONS", -1,
			}); err == nil {
				t.Fatalf("%s accepted PREFER_PARTITIONS -1", name)
			}

			if _, err := buildNativeCommand([]any{
				name, "jobs", "WORKER", "w", "LEASE_MS", int64(5000), "LIMIT", 1,
				"PARTITIONS", 0,
			}); err == nil {
				t.Fatalf("%s accepted PARTITIONS 0", name)
			}
		})
	}
}
