package ferricstore

import (
	"context"
	"reflect"
	"strings"
	"testing"
)

func TestSpawnChildrenSaysWhichStateIsMissing(t *testing.T) {
	children := []ChildSpec{{ID: "child", Type: "parcel"}}
	base := SpawnChildrenOptions{ID: "parent", PartitionKey: "p", FencingToken: Int64(1), Children: children}
	tests := []struct {
		name string
		opt  func(opt SpawnChildrenOptions) SpawnChildrenOptions
		want string
	}{
		{name: "success", want: "Success", opt: func(opt SpawnChildrenOptions) SpawnChildrenOptions { return opt }},
		{name: "failure", want: "Failure", opt: func(opt SpawnChildrenOptions) SpawnChildrenOptions { opt.Success = "packed"; return opt }},
		{name: "wait state", want: "WaitState", opt: func(opt SpawnChildrenOptions) SpawnChildrenOptions {
			opt.Success, opt.Failure = "packed", "needs_help"
			return opt
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			exec := &fakeExecutor{}
			_, err := NewClientWithExecutor(exec).SpawnChildren(context.Background(), test.opt(base))
			if err == nil || !strings.Contains(err.Error(), test.want) || len(exec.calls) != 0 {
				t.Fatalf("error = %v, sent %v", err, exec.calls)
			}
		})
	}
}

func TestSpawnChildrenThatNobodyWaitsForNeedsOnlySuccess(t *testing.T) {
	exec := &fakeExecutor{value: []byte("OK")}
	_, err := NewClientWithExecutor(exec).SpawnChildren(context.Background(), SpawnChildrenOptions{
		ID: "parent", PartitionKey: "p", FencingToken: Int64(1), Wait: "none", Success: "packed",
		Children: []ChildSpec{{ID: "child", Type: "parcel"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	call := exec.calls[0]
	if got := call[indexOf(call, "FAILURE")+1]; got != "packed" {
		t.Fatalf("FAILURE = %v in %v", got, call)
	}
}

func TestAChildCanStartInAnotherState(t *testing.T) {
	exec := &fakeExecutor{value: []byte("OK")}
	_, err := NewClientWithExecutor(exec).SpawnChildren(context.Background(), SpawnChildrenOptions{
		ID: "parent", PartitionKey: "p", FencingToken: Int64(1), Wait: "none", Success: "packed",
		Children: []ChildSpec{{ID: "a", Type: "parcel", State: "weigh"}, {ID: "b", Type: "parcel"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	command, err := buildNativeCommand(exec.calls[0])
	if err != nil {
		t.Fatal(err)
	}
	children := command.payload.(map[string]any)["children"].([]any)
	if got := children[0].(map[string]any)["state"]; got != "weigh" {
		t.Fatalf("first child = %v", children[0])
	}
	if _, found := children[1].(map[string]any)["state"]; found {
		t.Fatalf("second child = %v", children[1])
	}
}

func TestLineageReadsKeepOnlyWhatWasAskedFor(t *testing.T) {
	exec := &fakeExecutor{values: []any{
		flowQueryPageResponse([]any{}, false, nil), flowQueryPageResponse([]any{}, false, nil),
	}}
	client := NewClientWithExecutor(exec)
	if _, err := client.ByParent(context.Background(), "order-1", ReadOptions{
		PartitionKey: "p", Attributes: map[string]any{"region": "eu"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.ByRoot(context.Background(), "order-1", ReadOptions{PartitionKey: "p", TerminalOnly: Bool(true)}); err != nil {
		t.Fatal(err)
	}
	if query := asString(exec.calls[0][2]); !strings.Contains(query, "parent_flow_id = @lineage_id AND attribute['region'] = @attribute_0") {
		t.Fatalf("query = %s", query)
	}
	if query := asString(exec.calls[1][2]); !strings.Contains(query, "root_flow_id = @lineage_id AND state IN (@terminal_0, @terminal_1, @terminal_2)") {
		t.Fatalf("query = %s", query)
	}
}

func TestGetWithPayloadBringsWhatIsStored(t *testing.T) {
	payload, result := []byte(`{"sku":"book"}`), []byte(`"shipped"`)
	exec := &fakeExecutor{values: []any{
		map[string]any{"id": "a", "type": "order", "state": "completed", "payload": payload, "result": result},
		map[string]any{
			"id": "b", "type": "order", "state": "completed",
			"payload_omitted": true, "payload_ref": "ref:payload", "payload_size": int64(70_000),
			"result_omitted": true, "result_ref": "ref:result", "result_size": int64(90_000),
		},
		[]any{payload, result},
	}}
	client := NewClientWithExecutor(exec, WithCodec(JSONCodec{}))
	for _, id := range []string{"a", "b"} {
		order, err := client.GetWithPayload(context.Background(), id, "p", nil)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(order.Payload, map[string]any{"sku": "book"}) || order.Result != "shipped" {
			t.Fatalf("%s: payload %v, result %v", id, order.Payload, order.Result)
		}
	}
	if want := []any{"FLOW.GET", "a", "PARTITION", "p", "PAYLOAD"}; !reflect.DeepEqual(exec.calls[0], want) {
		t.Fatalf("call = %v, want %v", exec.calls[0], want)
	}
	if want := []any{"FLOW.VALUE.MGET", "ref:payload", "ref:result", "MAX_BYTES", int64(90_000)}; !reflect.DeepEqual(exec.calls[2], want) {
		t.Fatalf("call = %v, want %v", exec.calls[2], want)
	}
}

func TestSortedSetConditionsTravelWithTheMembers(t *testing.T) {
	for name, opt := range map[string]ZAddOptions{
		"one": {GT: true}, "two": {GT: true, CH: true}, "three": {XX: true, LT: true, CH: true},
	} {
		t.Run(name, func(t *testing.T) {
			exec := &fakeExecutor{value: int64(1)}
			if _, err := NewClientWithExecutor(exec).SortedSet().AddWithOptions(
				context.Background(), "board", opt, ZAddMember{Score: 130, Member: "mira"},
			); err != nil {
				t.Fatal(err)
			}
			command, err := buildNativeCommand(exec.calls[0])
			if err != nil {
				t.Fatal(err)
			}
			if command.opcode != nativeOpCommandExec {
				t.Fatalf("sent as %s with opcode %#x", command.name, command.opcode)
			}
		})
	}
	if _, err := buildNativeCommand([]any{"ZADD", "board", 1.0}); err == nil {
		t.Fatal("a score without a member was accepted")
	}
}
