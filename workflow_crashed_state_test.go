package ferricstore

import (
	"context"
	"testing"
)

// A claim for one state also brings Flows whose lease ran out in another one.
func crashedIn(state string) scriptedExecutorResult {
	return scriptedExecutorResult{value: []any{map[string]any{
		"id": "order-1", "type": "order", "state": "running", "run_state": state,
		"partition_key": "tenant:1", "lease_token": "lease-2", "fencing_token": int64(2),
	}}}
}

func chargeAndShip(exec Executor, ran *[]string) *Workflow {
	workflow := NewWorkflowClient(NewClientWithExecutor(exec)).Workflow("order", "charge")
	for _, state := range []string{"charge", "ship"} {
		workflow.State(state, func(_ context.Context, ctx WorkflowContext) (Outcome, error) {
			*ran = append(*ran, state+" for "+ctx.State())
			return CompleteWith(nil), nil
		})
	}
	return workflow
}

func TestWorkflowWorkerRunsTheHandlerOfTheStateACrashLeftTheFlowIn(t *testing.T) {
	exec := &scriptedExecutor{results: []scriptedExecutorResult{
		{value: []any{}}, crashedIn("charge"), {value: []byte("OK")},
	}}
	var ran []string

	result, err := chargeAndShip(exec, &ran).Worker("worker-1", nil, WorkerOptions{}).RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if len(ran) != 1 || ran[0] != "charge for charge" {
		t.Fatalf("handlers that ran = %v; want charge", ran)
	}
	if result.Claimed != 1 || result.Applied != 1 || result.Released != 0 {
		t.Fatalf("worker result = %+v", result)
	}
}

func TestWorkflowWorkerPutsACrashedFlowBackInAStateItDoesNotWorkOn(t *testing.T) {
	for _, state := range []string{"charge", "elsewhere"} {
		exec := &scriptedExecutor{results: []scriptedExecutorResult{
			crashedIn(state), {value: []byte("OK")},
		}}
		var ran []string

		result, err := chargeAndShip(exec, &ran).
			Worker("shipper-1", []string{"ship"}, WorkerOptions{}).RunOnce(context.Background())
		if err != nil {
			t.Fatal(err)
		}

		if len(ran) != 0 {
			t.Fatalf("handlers that ran for a Flow in %s = %v; want none", state, ran)
		}
		if result.Claimed != 1 || result.Applied != 0 || result.Released != 1 {
			t.Fatalf("worker result = %+v", result)
		}
		if len(exec.calls) != 2 {
			t.Fatalf("calls = %v; want a claim and a transition", exec.calls)
		}
		back := exec.calls[1]
		if back[0] != "FLOW.TRANSITION" || back[1] != "order-1" || back[2] != "running" || back[3] != state {
			t.Fatalf("the Flow in %s went back with %v", state, back)
		}
	}
}
