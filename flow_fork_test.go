package ferricstore

import (
	"context"
	"reflect"
	"testing"
)

func TestFlowForkCommandsUseTheirNativeOpcodes(t *testing.T) {
	tests := []struct {
		name   string
		opcode uint16
		args   []any
		want   map[string]any
	}{
		{
			name: "fork", opcode: 0x0259,
			args: []any{
				"FLOW.FORK", "page-1270", "TO_EVENT", "1764885720000-42", "GROUP", "bench",
				"ARM", "a", "COUNT", 5, "PARTITION", "realm-7", "EXPECTED_VERSION", int64(47),
				"TTL_MS", int64(604800000), "ATTRIBUTE", "code", "v41",
			},
			want: map[string]any{
				"id": "page-1270", "to_event": "1764885720000-42", "group": "bench", "arm": "a",
				"count": 5, "partition_key": "realm-7", "expected_version": int64(47),
				"ttl_ms": int64(604800000), "attributes": map[string]any{"code": "v41"},
			},
		},
		{
			name: "get", opcode: 0x025A,
			args: []any{"FLOW.FORK.GET", "bench"},
			want: map[string]any{"group": "bench"},
		},
		{
			name: "cancel", opcode: 0x025B,
			args: []any{"FLOW.FORK.CANCEL", "bench", "REASON", "done"},
			want: map[string]any{"group": "bench", "reason": "done"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			command, err := buildNativeCommand(test.args)
			if err != nil {
				t.Fatal(err)
			}
			if command.opcode != test.opcode {
				t.Fatalf("opcode = %#x, want %#x", command.opcode, test.opcode)
			}
			payload, ok := command.payload.(map[string]any)
			if !ok || !reflect.DeepEqual(payload, test.want) {
				t.Fatalf("payload = %#v, want %#v", command.payload, test.want)
			}
		})
	}
}

func TestFlowForkClaimNamesTheArmAndSkipsTheCompactPayload(t *testing.T) {
	command, err := buildNativeCommand([]any{
		"FLOW.CLAIM_DUE", "comic_page", "STATE", "lettering", "WORKER", "bench-v42",
		"LEASE_MS", int64(30000), "LIMIT", 5, "RETURN", "JOBS_COMPACT_ATTRS",
		"FORK_GROUP", "bench", "FORK_ARM", "b",
	})
	if err != nil {
		t.Fatal(err)
	}
	payload, ok := command.payload.(map[string]any)
	if !ok {
		t.Fatalf("fork claim used a compact payload: %#v", command.payload)
	}
	if payload["fork_group"] != "bench" || payload["fork_arm"] != "b" {
		t.Fatalf("payload = %#v", payload)
	}
	if claimDueCompactEligible(ClaimDueOptions{JobOnly: true, ForkGroup: "bench", ForkArm: "b"}) {
		t.Fatal("a fork claim must not take the compact claim path")
	}
}

func TestFlowForkClaimValidation(t *testing.T) {
	base := ClaimDueOptions{Type: "comic_page", Worker: "w", LeaseMS: 1000, Limit: 1}
	half := base
	half.ForkGroup = "bench"
	if err := validateClaimDueOptions(half); err == nil {
		t.Fatal("a fork group without an arm must be refused")
	}
	partitioned := base
	partitioned.ForkGroup, partitioned.ForkArm, partitioned.PartitionKey = "bench", "b", "realm-7"
	if err := validateClaimDueOptions(partitioned); err == nil {
		t.Fatal("a fork claim with a partition must be refused")
	}
}

func TestClientForkSendsTheCommandAndDecodesTheReply(t *testing.T) {
	exec := &fakeExecutor{value: map[interface{}]interface{}{
		"ids":           []any{"page-1270~bench~a~0", "page-1270~bench~a~1"},
		"type":          "comic_page#fork:bench:a",
		"partition_key": "__flow_fork__:bench",
		"group":         "bench",
		"arm":           "a",
		"source_id":     "page-1270",
		"event_id":      "1764885720000-42",
	}}
	client := NewClientWithExecutor(exec)

	result, err := client.Fork(context.Background(), ForkOptions{
		ID: "page-1270", ToEvent: "1764885720000-42", Group: "bench", Arm: "a", Count: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	wantArgs := []any{"FLOW.FORK", "page-1270", "TO_EVENT", "1764885720000-42", "GROUP", "bench", "ARM", "a", "COUNT", 2}
	if !reflect.DeepEqual(exec.calls[0], wantArgs) {
		t.Fatalf("args = %#v", exec.calls[0])
	}
	if len(result.IDs) != 2 || result.Type != "comic_page#fork:bench:a" || result.PartitionKey != "__flow_fork__:bench" {
		t.Fatalf("result = %#v", result)
	}
}

func TestClientForkGetAndCancel(t *testing.T) {
	exec := &fakeExecutor{values: []any{
		map[interface{}]interface{}{
			"group": "bench",
			"arms": map[interface{}]interface{}{
				"a": map[interface{}]interface{}{
					"type":   "comic_page#fork:bench:a",
					"counts": map[interface{}]interface{}{"completed": int64(2)},
					"runs": []any{map[interface{}]interface{}{
						"id": "page~bench~a~0", "state": "completed", "version": int64(4),
						"attempts": int64(1), "updated_at_ms": int64(9),
					}},
				},
			},
		},
		map[interface{}]interface{}{"group": "bench", "cancelled": []any{"page~bench~a~1"}, "already_terminal": int64(1), "failed": []any{}},
	}}
	client := NewClientWithExecutor(exec)

	group, err := client.ForkGet(context.Background(), "bench")
	if err != nil {
		t.Fatal(err)
	}
	if group.Arms["a"].Counts["completed"] != 2 || group.Arms["a"].Runs[0].Version != 4 {
		t.Fatalf("group = %#v", group)
	}
	cancelled, err := client.ForkCancel(context.Background(), "bench", "done")
	if err != nil {
		t.Fatal(err)
	}
	if len(cancelled.Cancelled) != 1 || cancelled.AlreadyTerminal != 1 {
		t.Fatalf("cancelled = %#v", cancelled)
	}
	if !reflect.DeepEqual(exec.calls[1], []any{"FLOW.FORK.CANCEL", "bench", "REASON", "done"}) {
		t.Fatalf("args = %#v", exec.calls[1])
	}
}
