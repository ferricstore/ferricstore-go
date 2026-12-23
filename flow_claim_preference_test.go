package ferricstore

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// preferenceOf is what a claim said it prefers, in the text form.
func preferenceOf(command []any) []any {
	start := indexOf(command, "PREFER_PARTITIONS")
	if start < 0 {
		return nil
	}
	end := start + 2 + command[start+1].(int)
	if end < len(command) && command[end] == "PREFER_WINDOW_MS" {
		end += 2
	}
	return command[start:end]
}

func preferringClaim() ClaimDueOptions {
	return ClaimDueOptions{
		Type: "jobs", Worker: "w", PartitionKey: "ANY", LeaseMS: 5000, Limit: 2, IncludeAttributes: Bool(false),
		PreferPartitions: []string{"warm", "next"}, PreferWindowMS: 7000,
	}
}

func TestEveryClaimNamesWhatItPrefers(t *testing.T) {
	claim := preferringClaim()
	reclaim := ReclaimOptions{
		Type: "jobs", Worker: "w", PartitionKey: "ANY",
		PreferPartitions: claim.PreferPartitions, PreferWindowMS: claim.PreferWindowMS,
	}
	ctx := context.Background()
	for name, call := range map[string]func(*Client) error{
		"ClaimDue":    func(c *Client) error { _, err := c.ClaimDue(ctx, claim); return err },
		"ClaimJobs":   func(c *Client) error { _, err := c.ClaimJobs(ctx, claim); return err },
		"Reclaim":     func(c *Client) error { _, err := c.Reclaim(ctx, reclaim); return err },
		"ReclaimJobs": func(c *Client) error { _, err := c.ReclaimJobs(ctx, reclaim); return err },
		"CompleteAndClaim": func(c *Client) error {
			_, err := c.CompleteAndClaim(ctx, CompleteAndClaimOptions{Claim: claim})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			exec := &fakeExecutor{value: []any{}}
			if err := call(NewClientWithExecutor(exec)); err != nil {
				t.Fatal(err)
			}
			want := []any{"PREFER_PARTITIONS", 2, "warm", "next", "PREFER_WINDOW_MS", int64(7000)}
			if got := preferenceOf(exec.calls[len(exec.calls)-1]); !reflect.DeepEqual(got, want) {
				t.Fatalf("claim prefers %#v, want %#v", got, want)
			}
		})
	}
}

func TestAClaimThatPrefersNothingIsTheClaimItWas(t *testing.T) {
	exec := &fakeExecutor{value: []any{}}
	client := NewClientWithExecutor(exec)
	claim := preferringClaim()
	claim.NowMS = 1000
	claim.PreferPartitions, claim.PreferWindowMS = nil, 0
	empty := claim
	empty.PreferPartitions, empty.PreferWindowMS = []string{}, 7000
	oneName := claim
	oneName.PreferPartitions = []string{"warm"}
	for _, options := range []ClaimDueOptions{claim, empty, oneName} {
		if _, err := client.ClaimDue(context.Background(), options); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(exec.calls[0], exec.calls[1]) {
		t.Fatalf("an empty preference changed the claim: %#v", exec.calls[1])
	}
	if got := preferenceOf(exec.calls[2]); !reflect.DeepEqual(got, []any{"PREFER_PARTITIONS", 1, "warm"}) {
		t.Fatalf("claim prefers %#v", got)
	}
}

func TestAPreferenceThatCannotBeOneIsRefused(t *testing.T) {
	for name, change := range map[string]func(*WorkerOptions){
		"empty name":      func(o *WorkerOptions) { o.PreferPartitions = []string{"warm", ""} },
		"negative window": func(o *WorkerOptions) { o.PreferPartitions, o.PreferWindowMS = []string{"warm"}, -1 },
	} {
		t.Run(name, func(t *testing.T) {
			var options WorkerOptions
			change(&options)
			exec := &fakeExecutor{value: []any{}}
			client := NewClientWithExecutor(exec)
			claim, reclaim := preferringClaim(), ReclaimOptions{Type: "jobs", Worker: "w"}
			claim.PreferPartitions, claim.PreferWindowMS = options.PreferPartitions, options.PreferWindowMS
			reclaim.PreferPartitions, reclaim.PreferWindowMS = options.PreferPartitions, options.PreferWindowMS
			_, claimErr := client.ClaimDue(context.Background(), claim)
			_, reclaimErr := client.Reclaim(context.Background(), reclaim)
			_, workerErr := NewQueueClient(client).Queue("jobs").Worker("w", ignoreJob, options).RunOnce(context.Background())
			for _, err := range []error{claimErr, reclaimErr, workerErr} {
				if err == nil || !strings.Contains(err.Error(), "prefer") {
					t.Fatalf("error %v does not name the preference", err)
				}
			}
			if len(exec.calls) != 0 {
				t.Fatalf("an invalid preference reached transport: %#v", exec.calls)
			}
		})
	}
	both := WorkerOptions{PreferPartitions: []string{"a"}, PreferPartitionsFunc: func() []string { return nil }}
	worker := NewQueueClient(NewClientWithExecutor(&fakeExecutor{})).Queue("jobs").Worker("w", ignoreJob, both)
	if _, err := worker.RunOnce(context.Background()); err == nil || !strings.Contains(err.Error(), "PreferPartitionsFunc") {
		t.Fatalf("a list and a function were both accepted: %v", err)
	}
}

func ignoreJob(context.Context, FlowRecord) error { return nil }

// The native protocol.

func TestAPreferenceGoesOutAsAMapAnOlderServerRefusesByName(t *testing.T) {
	for name, opcode := range map[string]uint16{"FLOW.CLAIM_DUE": nativeOpFlowClaimDue, "FLOW.RECLAIM": nativeOpFlowReclaim} {
		command, err := buildNativeCommand([]any{
			name, "jobs", "WORKER", "w", "LEASE_MS", 5000, "LIMIT", 1, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT",
			"PREFER_PARTITIONS", 2, "BLOCK", "next", "PREFER_WINDOW_MS", 7000,
		})
		if err != nil {
			t.Fatal(err)
		}
		payload, ok := command.payload.(map[string]any)
		if !ok || command.opcode != opcode {
			t.Fatalf("%s went out as %T with opcode %#x", name, command.payload, command.opcode)
		}
		if !reflect.DeepEqual(payload["prefer_partitions"], []string{"BLOCK", "next"}) || payload["prefer_window_ms"] != 7000 ||
			payload["partition_key"] != "ANY" || payload["block_ms"] != nil {
			t.Fatalf("%s payload %#v", name, payload)
		}
	}
}

func TestAPreferenceDoesNotMoveAClaimToAnotherNode(t *testing.T) {
	claim := []any{"jobs", "WORKER", "w", "PARTITIONS", 1, "p"}
	want, ok := flowPartitionRoutingKey("FLOW.CLAIM_DUE", claim, 1, true)
	if !ok {
		t.Fatal("the plain claim has no route")
	}
	for _, preferring := range [][]any{
		append(slices.Clone(claim), "PREFER_PARTITIONS", 1, "q"),
		{"jobs", "WORKER", "w", "PREFER_PARTITIONS", 1, "PARTITION", "PARTITIONS", 1, "p"},
	} {
		if got, ok := flowPartitionRoutingKey("FLOW.CLAIM_DUE", preferring, 1, true); !ok || !reflect.DeepEqual(got, want) {
			t.Fatalf("%v routes to %v, want %v", preferring, got, want)
		}
	}
	if flowHasPartitionOption("FLOW.CLAIM_DUE", []any{"jobs", "PREFER_PARTITIONS", 1, "PARTITION"}, 1) {
		t.Fatal("the name of a preferred partition was taken for an option")
	}
}

func preferenceHello(codecs map[string]uint16, prefers bool) map[string]any {
	hello := nativeHelloAdvertising(codecs)
	hello["capabilities"].(map[string]any)["claim_preference"] = prefers
	return hello
}

// compactPreference is the end of a compact claim of partition ANY that
// prefers warm, then next.
func compactPreference(windowMS int64) []byte {
	body := append([]byte{0x81}, compactNames("ANY")...)
	body = binary.BigEndian.AppendUint64(body, uint64(windowMS))
	body = binary.BigEndian.AppendUint32(body, 2)
	return append(body, compactNames("warm", "next")...)
}

func compactNames(names ...string) []byte {
	var body []byte
	for _, name := range names {
		body = binary.BigEndian.AppendUint32(body, uint32(len(name)))
		body = append(body, name...)
	}
	return body
}

func requirePreferenceMap(frame nativeFrame) error {
	if frame.opcode != nativeOpFlowClaimDue || frame.flags != 0 {
		return fmt.Errorf("claim opcode %#x flags %#x, want a FLOW.CLAIM_DUE map", frame.opcode, frame.flags)
	}
	value, _, err := decodeNativeValue(frame.body)
	if err != nil {
		return err
	}
	payload, err := nativeMap(value)
	if err != nil {
		return err
	}
	if names := fmt.Sprintf("%s", payload["prefer_partitions"]); names != "[warm next]" {
		return fmt.Errorf("claim prefers %s", names)
	}
	return nil
}

func claimedJobReply() []byte {
	var jobs bytes.Buffer
	jobs.WriteByte(nativeCompactFlowClaimJobs)
	writeCompactU32(&jobs, 1)
	writePipelineClaimForTest(&jobs, "c", "warm", "l3", 3)
	return jobs.Bytes()
}

func TestAClaimPrefersInItsCompactFormOnlyWhereTheServerReadsIt(t *testing.T) {
	for _, prefers := range []bool{true, false} {
		for window, wire := range map[int64]int64{0: -1, 7000: 7000} {
			t.Run(fmt.Sprintf("claim_preference=%v window=%d", prefers, window), func(t *testing.T) {
				server := startScriptedNativeServer(t, preferenceHello(nil, prefers),
					func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
						frame, err := readNativeRequestFrame(reader)
						if err != nil {
							return err
						}
						if !prefers {
							if err := requirePreferenceMap(frame); err != nil {
								return err
							}
						} else if !bytes.HasSuffix(frame.body, compactPreference(wire)) {
							return fmt.Errorf("claim body %x does not end in %x", frame.body, compactPreference(wire))
						}
						return writeNativeCompactTestResponse(writer, frame, nativeStatusOK, claimedJobReply())
					})
				claim := preferringClaim()
				claim.PreferWindowMS = window
				jobs, err := newScriptedClient(t, server.addr).ClaimJobs(context.Background(), claim)
				server.wait(t)
				if err != nil || len(jobs) != 1 {
					t.Fatalf("claimed %+v, err %v", jobs, err)
				}
			})
		}
	}
}

func TestAFusedClaimPrefersOnlyWhereTheServerReadsIt(t *testing.T) {
	options := completeAndClaimTestOptions()
	options.Claim = preferringClaim()
	server := startScriptedNativeServer(t, preferenceHello(completeAndClaimHello, true),
		func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
			frame, err := readFusedRequest(reader)
			if err != nil {
				return err
			}
			if !bytes.HasSuffix(frame.body, compactPreference(7000)) {
				return fmt.Errorf("fused body %x does not prefer", frame.body)
			}
			reply := fusedReply(allOKSection(2), claimedSection([3]string{"c", "warm", "l3"}))
			return writeNativeCompactTestResponse(writer, frame, nativeStatusOK, reply)
		})
	result, err := newScriptedClient(t, server.addr).CompleteAndClaim(context.Background(), options)
	server.wait(t)
	if err != nil || result.Completed != 2 || len(result.Claimed) != 1 {
		t.Fatalf("result %+v, err %v", result, err)
	}

	// Without it the two go apart, and the claim is refused by name.
	server = startScriptedNativeServer(t, preferenceHello(completeAndClaimHello, false),
		func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
			complete, err := readNativeRequestFrame(reader)
			if err != nil {
				return err
			}
			if complete.opcode != nativeOpFlowCompleteMany {
				return fmt.Errorf("first request opcode %#x, want FLOW.COMPLETE_MANY", complete.opcode)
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
		})
	client := newScriptedClient(t, server.addr)
	strict := options
	strict.NoFallback = true
	if _, err := client.CompleteAndClaim(context.Background(), strict); !errors.Is(err, ErrFlowCompleteAndClaimUnsupported) {
		t.Fatalf("NoFallback returned %v", err)
	}
	result, err = client.CompleteAndClaim(context.Background(), options)
	server.wait(t)
	if err != nil || result.Completed != 2 || len(result.Claimed) != 1 {
		t.Fatalf("result %+v, err %v", result, err)
	}
}

func TestAPushSubscriptionPrefersOnlyWhereTheServerReadsIt(t *testing.T) {
	options := pushTestOptions()
	options.Claim.PartitionKey = "ANY"
	options.Claim.PreferPartitions, options.Claim.PreferWindowMS = []string{"warm", "next"}, 7000
	server := startScriptedNativeServer(t, preferenceHello(pushHello, true),
		func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
			frame, err := readNativeRequestFrame(reader)
			if err != nil {
				return err
			}
			if frame.opcode != nativeOpFlowPushSubscribe || !bytes.HasSuffix(frame.body, compactPreference(7000)) {
				return fmt.Errorf("opcode %#x body %x does not subscribe with a preference", frame.opcode, frame.body)
			}
			return writeOK(writer, frame)
		})
	if _, err := newScriptedClient(t, server.addr).OpenPushSubscription(context.Background(), options); err != nil {
		t.Fatal(err)
	}
	server.wait(t)

	server = startScriptedNativeServer(t, preferenceHello(pushHello, false),
		func(reader *bufio.Reader, writer *bufio.Writer, _ net.Conn) error {
			frame, err := readNativeRequestFrame(reader)
			if err != nil {
				return err
			}
			if frame.opcode != nativeOpFlowPushSubscribe || bytes.Contains(frame.body, []byte("warm")) {
				return fmt.Errorf("a refused subscription was sent: opcode %#x body %x", frame.opcode, frame.body)
			}
			return writeOK(writer, frame)
		})
	client := newScriptedClient(t, server.addr)
	if _, err := client.OpenPushSubscription(context.Background(), options); !errors.Is(err, ErrClaimPreferenceUnsupported) {
		t.Fatalf("an older server's subscription returned %v", err)
	}
	// A list that is empty just now is no preference.
	options.Claim.PreferPartitions = nil
	if _, err := client.OpenPushSubscription(context.Background(), options); err != nil {
		t.Fatal(err)
	}
	server.wait(t)
}

// Workers.

// loadedModels is what a worker holds, changing from claim to claim.
func loadedModels() func() []string {
	held := [][]string{{"a"}, {"b", "a"}, {}}
	return func() []string {
		if len(held) == 0 {
			return []string{"c"}
		}
		next := held[0]
		held = held[1:]
		return next
	}
}

func requirePreferences(t *testing.T, calls [][]any, want ...[]any) {
	t.Helper()
	var got [][]any
	for _, call := range calls {
		got = append(got, preferenceOf(call))
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("claims preferred %#v, want %#v", got, want)
	}
}

func TestWorkersAskWhatTheyPreferBeforeEachClaim(t *testing.T) {
	want := [][]any{
		{"PREFER_PARTITIONS", 1, "a", "PREFER_WINDOW_MS", int64(7000)},
		{"PREFER_PARTITIONS", 2, "b", "a", "PREFER_WINDOW_MS", int64(7000)},
		nil,
		{"PREFER_PARTITIONS", 1, "c", "PREFER_WINDOW_MS", int64(7000)},
	}
	exec := &fakeExecutor{value: []any{}}
	client := NewClientWithExecutor(exec)
	queue := NewQueueClient(client).Queue("jobs").Worker("w", ignoreJob, WorkerOptions{
		PartitionKey: "ANY", PreferPartitionsFunc: loadedModels(), PreferWindowMS: 7000,
	})
	for range want {
		if _, err := queue.RunOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	requirePreferences(t, exec.calls, want...)

	exec.calls = nil
	workflow := NewWorkflowClient(client).Workflow("jobs", "one")
	for _, state := range []string{"one", "two"} {
		workflow.State(state, func(context.Context, WorkflowContext) (Outcome, error) { return CompleteWith(nil), nil })
	}
	worker := workflow.Worker("w", nil, WorkerOptions{
		PartitionKey: "ANY", PreferPartitionsFunc: loadedModels(), PreferWindowMS: 7000,
	})
	for range 2 {
		if _, err := worker.RunOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	requirePreferences(t, exec.calls, want...)
}

func TestAWorkerKeepsTheListItWasGiven(t *testing.T) {
	exec := &fakeExecutor{value: []any{}}
	prefer := []string{"q"}
	worker := NewQueueClient(NewClientWithExecutor(exec)).Queue("jobs").Worker("w", ignoreJob, WorkerOptions{
		PartitionKeys: []string{"p", "q"}, PreferPartitions: prefer,
	})
	prefer[0] = "p"
	if _, err := worker.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	requirePreferences(t, exec.calls, []any{"PREFER_PARTITIONS", 1, "q"})
}
