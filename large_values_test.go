package ferricstore

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
)

const serverInlineLimit = 65_536

// largeValueExecutor is a server that holds one large value. Without MAX_BYTES it
// answers only the size of it, as ferricstore2 does.
type largeValueExecutor struct {
	record  map[string]any
	value   []byte
	largest int64
	reads   int
}

func (e *largeValueExecutor) Do(_ context.Context, args ...any) (any, error) {
	if args[0] != "FLOW.VALUE.MGET" {
		return e.record, nil
	}
	e.reads++
	limit := int64(serverInlineLimit)
	if len(args) > 3 && args[len(args)-2] == "MAX_BYTES" {
		limit = args[len(args)-1].(int64)
	}
	if e.largest > 0 {
		limit = min(limit, e.largest)
	}
	if int64(len(e.value)) > limit {
		return []any{map[string]any{"ref": "ref-1", "value_omitted": true, "value_size": int64(len(e.value))}}, nil
	}
	return []any{e.value}, nil
}

func largeValueClient(t *testing.T, record map[string]any) (*Client, *largeValueExecutor, string) {
	t.Helper()
	report := strings.Repeat("x", 200_000)
	encoded, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	exec := &largeValueExecutor{record: record, value: encoded}
	return NewClientWithExecutor(exec, WithCodec(JSONCodec{})), exec, report
}

func TestValueMGetBringsLargeValuesWhole(t *testing.T) {
	client, exec, report := largeValueClient(t, nil)

	values, err := client.ValueMGet(context.Background(), []string{"ref-1"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(values, []any{report}) || exec.reads != 1 {
		t.Fatalf("got a %T in %d reads; want the whole value in one", values[0], exec.reads)
	}

	values, err = client.ValueMGet(context.Background(), []string{"ref-1"}, Int64(1_000))
	if err != nil {
		t.Fatal(err)
	}
	if left, ok := values[0].(map[string]any); !ok || left["value_size"] != int64(200_002) {
		t.Fatalf("got a %T; want the size of the value", values[0])
	}
}

func TestStepReplayBringsALargeResultWhole(t *testing.T) {
	record := durableStepFlowRecord(map[string]any{durableStepGoldenKey: map[string]any{"ref": "ref-1"}})
	record["run_state"] = "charged"
	delete(record, "payload")
	client, exec, report := largeValueClient(t, record)
	job := durableStepClaim()
	job.RunState = "charged"
	mustNotRun := func() (any, error) { return nil, errors.New("must not run") }

	_, result, err := client.Step(context.Background(), job, "charge-customer:v1", mustNotRun, "charged")
	if err != nil {
		t.Fatal(err)
	}
	if result != report || exec.reads != 1 {
		t.Fatalf("got a %T in %d reads; want the whole result in one", result, exec.reads)
	}

	// The size of a result is never taken for the result.
	exec.largest = serverInlineLimit
	_, result, err = client.Step(context.Background(), job, "charge-customer:v1", mustNotRun, "charged")
	if err == nil || !strings.Contains(err.Error(), "too large") {
		t.Fatalf("result = %v, err = %v; want an error", result, err)
	}
}

func TestChildResultsBringALargeResultWhole(t *testing.T) {
	record := childGroupTestRecord()
	record["child_groups"].(map[string]any)["parts"].(map[string]any)["results"] = map[string]any{
		"report-1:part-1": map[string]any{"result_ref": "ref-1"},
	}
	client, _, report := largeValueClient(t, record)

	group, err := client.ChildResults(context.Background(), "report-1", ChildResultsOptions{GroupID: "parts"})
	if err != nil {
		t.Fatal(err)
	}
	if group.Children[0].Result != report {
		t.Fatalf("result is a %T; want the whole value", group.Children[0].Result)
	}
}
