//go:build integration

package ferricstore

import (
	"context"
	"testing"
	"time"
)

// A worker dies with an order in "ship". The next claim is for "charge", and
// brings the order all the same.
func TestIntegrationWorkflowWorkerFollowsTheStateACrashLeftTheFlowIn(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	client := integrationClient(RawCodec{})
	defer client.Close()
	typeName := "go-sdk-crashed-state-" + integrationSuffix("workflow")
	id := typeName + ":order"

	var ran []string
	workflow := NewWorkflowClient(client).Workflow(typeName, "ship")
	for _, state := range []string{"charge", "ship"} {
		workflow.State(state, func(context.Context, WorkflowContext) (Outcome, error) {
			ran = append(ran, state)
			return CompleteWith(nil), nil
		})
	}
	dies := func() {
		jobs := must[[]ClaimedItem](t)(client.ClaimJobs(ctx, ClaimDueOptions{
			Type: typeName, State: "ship", Worker: "dies", Limit: 1, LeaseMS: 50,
		}))
		requireLen(t, jobs, 1)
		time.Sleep(200 * time.Millisecond)
	}

	_ = must[any](t)(workflow.Start(ctx, id, nil, CreateOptions{}))
	dies()
	cashier := must[WorkflowWorkerResult](t)(
		workflow.Worker("cashier", []string{"charge"}, WorkerOptions{}).RunOnce(ctx))
	if cashier.Claimed != 1 || cashier.Released != 1 || len(ran) != 0 {
		t.Fatalf("a worker for charge did %+v and ran %v", cashier, ran)
	}

	dies()
	all := must[WorkflowWorkerResult](t)(workflow.Worker("all", nil, WorkerOptions{}).RunOnce(ctx))
	if all.Applied != 1 || len(ran) != 1 || ran[0] != "ship" {
		t.Fatalf("a worker for all states did %+v and ran %v", all, ran)
	}
	if flow := must[*FlowRecord](t)(client.Get(ctx, id, "", nil)); flow == nil || flow.State != "completed" {
		t.Fatalf("the Flow is %+v", flow)
	}
}
