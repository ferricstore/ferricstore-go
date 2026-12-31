package ferricstore

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func v0218Hello(codecs map[string]uint16, caps map[string]bool) map[string]any {
	hello := nativeHelloAdvertising(codecs)
	capabilities := hello["capabilities"].(map[string]any)
	capabilities["claim_preference"] = true
	capabilities["claim_state_preference"] = true
	capabilities["worker_heartbeat"] = true
	capabilities["flow_archive"] = true
	for k, v := range caps {
		capabilities[k] = v
	}
	return hello
}

func preferStatesOf(command []any) []any {
	start := indexOf(command, "PREFER_STATES")
	if start < 0 {
		return nil
	}
	end := start + 2 + command[start+1].(int)
	if end < len(command) && command[end] == "PREFER_WINDOW_MS" {
		end += 2
	}
	return command[start:end]
}

func compactStatePreference(windowMS int64, partitions, states []string) []byte {
	mode := byte(0x01) // PartitionKey = "ANY"
	if len(partitions) > 0 {
		mode |= nativeCompactClaimPreference
	}
	if len(states) > 0 {
		mode |= nativeCompactClaimStatePreference
	}
	body := append([]byte{mode}, compactNames("ANY")...)
	if len(partitions) > 0 || len(states) > 0 {
		body = binary.BigEndian.AppendUint64(body, uint64(windowMS))
	}
	if len(partitions) > 0 {
		body = binary.BigEndian.AppendUint32(body, uint32(len(partitions)))
		body = append(body, compactNames(partitions...)...)
	}
	if len(states) > 0 {
		body = binary.BigEndian.AppendUint32(body, uint32(len(states)))
		body = append(body, compactNames(states...)...)
	}
	return body
}

func TestPreferStatesValidation(t *testing.T) {
	ctx := context.Background()
	makeN := func(prefix string, n int) []string {
		out := make([]string, n)
		for i := range n {
			out[i] = fmt.Sprintf("%s-%d", prefix, i)
		}
		return out
	}

	invalid := []struct {
		name  string
		claim ClaimDueOptions
		want  string
	}{
		{
			name:  "empty state entry",
			claim: ClaimDueOptions{Type: "page", Worker: "w", PreferStates: []string{"draw", ""}},
			want:  "non-empty",
		},
		{
			name:  "running refused",
			claim: ClaimDueOptions{Type: "page", Worker: "w", PreferStates: []string{"running"}},
			want:  "running",
		},
		{
			name:  "any refused lowercase",
			claim: ClaimDueOptions{Type: "page", Worker: "w", PreferStates: []string{"any"}},
			want:  "any",
		},
		{
			name:  "ANY refused uppercase",
			claim: ClaimDueOptions{Type: "page", Worker: "w", PreferStates: []string{"ANY"}},
			want:  "any",
		},
		{
			name:  "duplicate state",
			claim: ClaimDueOptions{Type: "page", Worker: "w", PreferStates: []string{"draw", "letter", "draw"}},
			want:  "duplicate",
		},
		{
			name:  "more than 16 states",
			claim: ClaimDueOptions{Type: "page", Worker: "w", PreferStates: makeN("s", 17)},
			want:  "at most 16",
		},
		{
			name:  "not in single State filter",
			claim: ClaimDueOptions{Type: "page", Worker: "w", State: "draw", PreferStates: []string{"letter"}},
			want:  "not in claimed states",
		},
		{
			name:  "not in multi States filter",
			claim: ClaimDueOptions{Type: "page", Worker: "w", States: []string{"draw", "letter"}, PreferStates: []string{"ink"}},
			want:  "not in claimed states",
		},
		{
			name:  "product 9x8 exceeds 64",
			claim: ClaimDueOptions{Type: "page", Worker: "w", PartitionKey: "ANY", PreferPartitions: makeN("p", 9), PreferStates: makeN("s", 8)},
			want:  "at most 64",
		},
		{
			name:  "product 5x16 exceeds 64",
			claim: ClaimDueOptions{Type: "page", Worker: "w", PartitionKey: "ANY", PreferPartitions: makeN("p", 5), PreferStates: makeN("s", 16)},
			want:  "at most 64",
		},
		{
			name:  "negative window with PreferStates",
			claim: ClaimDueOptions{Type: "page", Worker: "w", PreferStates: []string{"draw"}, PreferWindowMS: -1},
			want:  "prefer window",
		},
	}

	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			exec := &fakeExecutor{value: []any{}}
			client := NewClientWithExecutor(exec)
			if _, err := client.ClaimDue(ctx, tc.claim); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ClaimDue err = %v, want substring %q", err, tc.want)
			}
			if len(exec.calls) != 0 {
				t.Fatalf("invalid claim reached transport: %#v", exec.calls)
			}
		})
	}

	// Valid boundary combinations: 8x8=64, 4x16=64, State="ANY", States=["ANY"], empty PreferStates.
	valid := []ClaimDueOptions{
		{Type: "page", Worker: "w", PartitionKey: "ANY", PreferPartitions: makeN("p", 8), PreferStates: makeN("s", 8)},
		{Type: "page", Worker: "w", PartitionKey: "ANY", PreferPartitions: makeN("p", 4), PreferStates: makeN("s", 16)},
		{Type: "page", Worker: "w", State: "ANY", PreferStates: []string{"draw", "letter"}},
		{Type: "page", Worker: "w", States: []string{"ANY"}, PreferStates: []string{"draw"}},
		{Type: "page", Worker: "w", States: []string{"draw", "letter"}, PreferStates: []string{"draw"}},
		{Type: "page", Worker: "w", PreferStates: []string{}},
	}
	for i, claim := range valid {
		exec := &fakeExecutor{value: []any{}}
		if _, err := NewClientWithExecutor(exec).ClaimDue(ctx, claim); err != nil {
			t.Fatalf("valid case %d failed: %v", i, err)
		}
	}
}

func TestReclaimDoesNotTakePreferStates(t *testing.T) {
	if _, hasField := reflect.TypeFor[ReclaimOptions]().FieldByName("PreferStates"); hasField {
		t.Fatal("ReclaimOptions must not expose PreferStates")
	}
	if _, err := buildNativeCommand([]any{
		"FLOW.RECLAIM", "jobs", "WORKER", "w", "LEASE_MS", 5000, "LIMIT", 1,
		"PREFER_STATES", 1, "draw",
	}); err == nil || !strings.Contains(err.Error(), "FLOW.RECLAIM") {
		t.Fatalf("FLOW.RECLAIM with PREFER_STATES err = %v, want rejection", err)
	}
}

func TestPreferStatesTextMapAndRouting(t *testing.T) {
	exec := &fakeExecutor{value: []any{}}
	client := NewClientWithExecutor(exec)
	claim := ClaimDueOptions{
		Type: "page", Worker: "artist-1", PartitionKey: "ANY",
		PreferPartitions: []string{"book-7"},
		PreferStates:     []string{"draw", "ink"},
		PreferWindowMS:   9000,
	}
	if _, err := client.ClaimDue(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	got := exec.calls[0]
	wantStates := []any{"PREFER_STATES", 2, "draw", "ink", "PREFER_WINDOW_MS", int64(9000)}
	if actual := preferStatesOf(got); !reflect.DeepEqual(actual, wantStates) {
		t.Fatalf("PREFER_STATES args = %#v, want %#v", actual, wantStates)
	}

	// Native map builder sets prefer_states and requires claim_state_preference capability.
	cmd, err := buildNativeCommand([]any{
		"FLOW.CLAIM_DUE", "page", "WORKER", "w", "LEASE_MS", int64(5000), "LIMIT", 2,
		"PARTITION", "ANY", "PREFER_STATES", 2, "draw", "PARTITION", "PREFER_WINDOW_MS", int64(9000),
		"RETURN", "RECORDS",
	})
	if err != nil {
		t.Fatal(err)
	}
	payload := cmd.payload.(map[string]any)
	if !reflect.DeepEqual(payload["prefer_states"], []string{"draw", "PARTITION"}) || payload["prefer_window_ms"] != int64(9000) {
		t.Fatalf("FLOW.CLAIM_DUE map payload = %#v", payload)
	}
	if cmd.requiredCap != nativeCapClaimStatePreference {
		t.Fatalf("requiredCap = %v, want nativeCapClaimStatePreference", cmd.requiredCap)
	}

	// Topology routing skips PREFER_STATES values named PARTITION.
	if flowHasPartitionOption("FLOW.CLAIM_DUE", []any{"page", "PREFER_STATES", 1, "PARTITION"}, 1) {
		t.Fatal("PREFER_STATES value 'PARTITION' was misread as a PARTITION option")
	}

	// PREFER_STATES 0 is allowed in map parser and requires no capability; -1 is rejected.
	zeroCmd, err := buildNativeCommand([]any{
		"FLOW.CLAIM_DUE", "page", "WORKER", "w", "LEASE_MS", int64(5000), "LIMIT", 1, "PREFER_STATES", 0,
	})
	if err != nil || zeroCmd.requiredCap != nativeCapNone {
		t.Fatalf("PREFER_STATES 0 = (%+v, %v)", zeroCmd, err)
	}
	if _, err := buildNativeCommand([]any{
		"FLOW.CLAIM_DUE", "page", "WORKER", "w", "LEASE_MS", int64(5000), "LIMIT", 1, "PREFER_STATES", -1,
	}); err == nil {
		t.Fatal("PREFER_STATES -1 was accepted")
	}
}

func TestPreferStatesCompactWireEncodingAndCapabilityGate(t *testing.T) {
	cases := []struct {
		name       string
		partitions []string
		states     []string
		windowMS   int64
		wireWindow int64
	}{
		{"states only default window", nil, []string{"draw", "letter"}, 0, -1},
		{"states only explicit window", nil, []string{"draw"}, 7500, 7500},
		{"partitions and states shared window", []string{"book-7", "book-8"}, []string{"draw", "letter"}, 7500, 7500},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wantSuffix := compactStatePreference(tc.wireWindow, tc.partitions, tc.states)
			server := startScriptedNativeServer(t, v0218Hello(completeAndClaimHello, nil),
				func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
					// 1. ClaimJobs (0x0203)
					frame, err := readNativeRequestFrame(reader)
					if err != nil {
						return err
					}
					if frame.opcode != nativeOpFlowClaimDue || frame.flags != nativeFlagCustomPayload || !bytes.HasSuffix(frame.body, wantSuffix) {
						return fmt.Errorf("ClaimJobs opcode %#x flags %#x body %x does not end in %x", frame.opcode, frame.flags, frame.body, wantSuffix)
					}
					if err := writeNativeCompactTestResponse(writer, frame, nativeStatusOK, claimedJobReply()); err != nil {
						return err
					}
					// 2. CompleteAndClaim (0x025C)
					fused, err := readFusedRequest(reader)
					if err != nil {
						return err
					}
					if !bytes.HasSuffix(fused.body, wantSuffix) {
						return fmt.Errorf("CompleteAndClaim body %x does not end in %x", fused.body, wantSuffix)
					}
					reply := fusedReply(allOKSection(2), claimedSection([3]string{"c", "warm", "l3"}))
					return writeNativeCompactTestResponse(writer, fused, nativeStatusOK, reply)
				})
			client := newScriptedClient(t, server.addr)
			claim := ClaimDueOptions{
				Type: "page", Worker: "artist-1", PartitionKey: "ANY", IncludeAttributes: Bool(false),
				PreferPartitions: tc.partitions, PreferStates: tc.states, PreferWindowMS: tc.windowMS,
			}
			jobs, err := client.ClaimJobs(context.Background(), claim)
			if err != nil || len(jobs) != 1 {
				t.Fatalf("ClaimJobs = (%+v, %v)", jobs, err)
			}
			opt := completeAndClaimTestOptions()
			opt.Claim = claim
			opt.NoFallback = true
			res, err := client.CompleteAndClaim(context.Background(), opt)
			server.wait(t)
			if err != nil || res.Completed != 2 || len(res.Claimed) != 1 {
				t.Fatalf("CompleteAndClaim = (%+v, %v)", res, err)
			}
		})
	}
}

func TestPreferStatesRefusedLocallyOnOlderNativeServer(t *testing.T) {
	done := make(chan struct{})
	hello := v0218Hello(pushHello, map[string]bool{"claim_state_preference": false})
	server := startScriptedNativeServer(t, hello,
		func(reader *bufio.Reader, _ *bufio.Writer, conn net.Conn) error {
			<-done
			return expectNoFurtherFrames(reader, conn, 100*time.Millisecond)
		})
	client := newScriptedClient(t, server.addr)
	claim := ClaimDueOptions{
		Type: "page", Worker: "w", PartitionKey: "ANY", PreferStates: []string{"draw"},
	}

	// ClaimJobs (compact), ClaimDue (map), CompleteAndClaim (both fused and non-compact fallback),
	// and OpenPushSubscription MUST all fail locally without sending a single frame.
	for name, fn := range map[string]func() error{
		"ClaimJobs": func() error { _, err := client.ClaimJobs(context.Background(), claim); return err },
		"ClaimDue":  func() error { _, err := client.ClaimDue(context.Background(), claim); return err },
		"CompleteAndClaim": func() error {
			opt := completeAndClaimTestOptions()
			opt.Claim = claim
			_, err := client.CompleteAndClaim(context.Background(), opt)
			return err
		},
		"CompleteAndClaimWithResult": func() error {
			opt := completeAndClaimTestOptions()
			opt.Complete.Result = "done"
			opt.Claim = claim
			_, err := client.CompleteAndClaim(context.Background(), opt)
			return err
		},
		"OpenPushSubscription": func() error {
			opt := pushTestOptions()
			opt.Claim.PartitionKey = "ANY"
			opt.Claim.PreferStates = []string{"draw"}
			_, err := client.OpenPushSubscription(context.Background(), opt)
			return err
		},
	} {
		err := fn()
		if !errors.Is(err, ErrClaimStatePreferenceUnsupported) || !strings.Contains(err.Error(), "requires ferricstore2 0.2.18 or newer") {
			t.Fatalf("%s on older server returned %v, want ErrClaimStatePreferenceUnsupported", name, err)
		}
	}
	close(done)
	server.wait(t)
}

func TestPreferStatesHTTPRefusalMappedOnOlderServer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"encoding":"ferricstore-json-v1","results":[{"status":"error","error":{"code":"error","message":"ERR syntax error"}}]}`))
	}))
	defer srv.Close()

	client, err := NewClientFromURL(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()

	_, err = client.ClaimDue(context.Background(), ClaimDueOptions{
		Type: "page", Worker: "w", PartitionKey: "ANY", PreferStates: []string{"draw"},
	})
	if !errors.Is(err, ErrClaimStatePreferenceUnsupported) || !strings.Contains(err.Error(), "requires ferricstore2 0.2.18 or newer") {
		t.Fatalf("HTTP older server refusal = %v, want ErrClaimStatePreferenceUnsupported", err)
	}
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("expected wrapped *HTTPError, got %T", err)
	}
}

func TestWorkersPreferStatesStaticAndDynamic(t *testing.T) {
	// Mutual exclusion.
	both := WorkerOptions{PreferStates: []string{"draw"}, PreferStatesFunc: func() []string { return nil }}
	if _, err := NewQueueClient(NewClientWithExecutor(&fakeExecutor{})).Queue("page").Worker("w", ignoreJob, both).RunOnce(context.Background()); err == nil || !strings.Contains(err.Error(), "PreferStatesFunc") {
		t.Fatalf("PreferStates + PreferStatesFunc err = %v", err)
	}

	// QueueWorker dynamic PreferStatesFunc called once per claim.
	var calls int
	exec := &fakeExecutor{value: []any{}}
	qWorker := NewQueueClient(NewClientWithExecutor(exec)).Queue("page").Worker("w", ignoreJob, WorkerOptions{
		States: []string{"draw", "letter"},
		PreferStatesFunc: func() []string {
			calls++
			if calls == 1 {
				return []string{"draw"}
			}
			return []string{"letter", "draw"}
		},
		PreferWindowMS: 5000,
	})
	for range 2 {
		if _, err := qWorker.RunOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 2 {
		t.Fatalf("PreferStatesFunc called %d times, want 2", calls)
	}
	if got := preferStatesOf(exec.calls[0]); !reflect.DeepEqual(got, []any{"PREFER_STATES", 1, "draw", "PREFER_WINDOW_MS", int64(5000)}) {
		t.Fatalf("first claim prefer_states = %#v", got)
	}
	if got := preferStatesOf(exec.calls[1]); !reflect.DeepEqual(got, []any{"PREFER_STATES", 2, "letter", "draw", "PREFER_WINDOW_MS", int64(5000)}) {
		t.Fatalf("second claim prefer_states = %#v", got)
	}

	// WorkflowWorker with PreferStates uses multi-state claim and dispatches by RunState.
	var handled []string
	wfExec := &funcExecutor{fn: func(_ context.Context, args []any) (any, error) {
		switch args[0] {
		case "FLOW.CLAIM_DUE":
			return []any{
				map[string]any{"id": "f1", "type": "page", "state": "running", "run_state": "draw", "lease_token": "l1", "fencing_token": int64(1)},
				map[string]any{"id": "f2", "type": "page", "state": "running", "run_state": "letter", "lease_token": "l2", "fencing_token": int64(1)},
			}, nil
		default:
			return "OK", nil
		}
	}}
	wf := NewWorkflowClient(NewClientWithExecutor(wfExec)).Workflow("page", "draw").
		State("draw", func(_ context.Context, w WorkflowContext) (Outcome, error) {
			handled = append(handled, "draw:"+w.ID())
			return CompleteWith("drawn"), nil
		}).
		State("letter", func(_ context.Context, w WorkflowContext) (Outcome, error) {
			handled = append(handled, "letter:"+w.ID())
			return CompleteWith("lettered"), nil
		})
	res, err := wf.Worker("artist-1", nil, WorkerOptions{
		PreferStates: []string{"draw"},
	}).RunOnce(context.Background())
	if err != nil || res.ClaimCalls != 1 || res.Applied != 2 {
		t.Fatalf("WorkflowWorker RunOnce = (%+v, %v), want 1 claim call and 2 applied", res, err)
	}
	if !reflect.DeepEqual(handled, []string{"draw:f1", "letter:f2"}) {
		t.Fatalf("handled = %v", handled)
	}
	if got := preferStatesOf(wfExec.calls[0]); !reflect.DeepEqual(got, []any{"PREFER_STATES", 1, "draw"}) {
		t.Fatalf("workflow claim prefer_states = %#v", got)
	}
}

func TestNativeCloseConnResetsV0218Capabilities(t *testing.T) {
	done := make(chan struct{})
	server := startScriptedNativeServer(t, v0218Hello(nil, nil),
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
	before := [3]bool{exec.claimStatePreference, exec.workerHeartbeat, exec.flowArchive}
	_ = exec.closeConnLocked()
	after := [3]bool{exec.claimStatePreference, exec.workerHeartbeat, exec.flowArchive}
	exec.mu.Unlock()
	close(done)
	server.wait(t)
	if before != [3]bool{true, true, true} {
		t.Fatalf("before disconnect caps = %v, want all true", before)
	}
	if after != [3]bool{false, false, false} {
		t.Fatalf("after disconnect caps = %v, want all false", after)
	}
}
