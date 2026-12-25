//go:build integration

package ferricstore

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

// bigPayload is above the 64 KiB a read returns inline.
func bigPayload(marker string) map[string]any {
	return map[string]any{"marker": marker, "text": strings.Repeat("x", 200_000)}
}

func TestIntegrationQueueWorkerGetsPayloadsAboveTheInlineLimit(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	client := integrationClient(JSONCodec{})
	defer client.Close()

	runID := integrationSuffix("big-queue")
	queue := NewQueueClient(client).Queue("go-sdk-big-queue-" + runID)
	sent := map[string]any{
		"small-" + runID: map[string]any{"marker": "small", "text": "x"},
		"big-a-" + runID: bigPayload("a"),
		"big-b-" + runID: bigPayload("b"),
	}
	for id, payload := range sent {
		must[*FlowRecord](t)(queue.Enqueue(ctx, id, payload, CreateOptions{}))
	}

	seen := map[string]any{}
	worker := queue.Worker("go-sdk-big-worker-"+runID, func(_ context.Context, job FlowRecord) error {
		seen[job.ID] = job.Payload
		return nil
	}, WorkerOptions{BatchSize: 2, Concurrency: 1})
	for attempt := 0; attempt < 10 && len(seen) < len(sent); attempt++ {
		must[QueueWorkerResult](t)(worker.RunOnce(ctx))
	}

	if !reflect.DeepEqual(seen, sent) {
		t.Fatalf("worker payloads differ: got %d of %d, big-a whole: %v", len(seen), len(sent), reflect.DeepEqual(seen["big-a-"+runID], sent["big-a-"+runID]))
	}
}

func TestIntegrationWorkflowHandlersGetPayloadsAboveTheInlineLimit(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	client := integrationClient(JSONCodec{})
	defer client.Close()

	runID := integrationSuffix("big-flow")
	payload := bigPayload("workflow")
	seen := map[string]any{}
	workflow := NewWorkflowClient(client).Workflow("go-sdk-big-flow-"+runID, "received")
	workflow.State("received", func(_ context.Context, w WorkflowContext) (Outcome, error) {
		seen["received"] = w.Payload()
		return TransitionTo("stored", nil), nil
	})
	workflow.State("stored", func(_ context.Context, w WorkflowContext) (Outcome, error) {
		seen["stored"] = w.Payload()
		return CompleteWith(map[string]any{"ok": true}), nil
	})
	must[*FlowRecord](t)(workflow.Start(ctx, "doc-"+runID, payload, CreateOptions{}))

	for attempt := 0; attempt < 10 && len(seen) < 2; attempt++ {
		must[WorkflowWorkerResult](t)(workflow.Worker("go-sdk-big-flow-worker-"+runID, nil, WorkerOptions{}).RunOnce(ctx))
	}

	if !reflect.DeepEqual(seen, map[string]any{"received": payload, "stored": payload}) {
		t.Fatalf("handlers saw %d states; received whole: %v", len(seen), reflect.DeepEqual(seen["received"], payload))
	}
}

func TestIntegrationGetNamesAPayloadAboveTheInlineLimit(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	client := integrationClient(JSONCodec{})
	defer client.Close()

	runID := integrationSuffix("big-get")
	payload := bigPayload("get")
	queue := NewQueueClient(client).Queue("go-sdk-big-get-" + runID)
	must[*FlowRecord](t)(queue.Enqueue(ctx, "doc-"+runID, payload, CreateOptions{}))

	record := must[*FlowRecord](t)(client.Get(ctx, "doc-"+runID, "", nil))
	if record == nil || record.Payload != nil || record.PayloadRef == "" {
		t.Fatalf("record payload %T, ref %q", record.Payload, record.PayloadRef)
	}
	values := must[[]any](t)(client.ValueMGet(ctx, []string{record.PayloadRef}, nil))
	if !reflect.DeepEqual(values, []any{payload}) {
		t.Fatal("ValueMGet did not read the whole payload")
	}
}

func TestIntegrationAStepThatWasDoneGivesItsWholeResult(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	client := integrationClient(JSONCodec{})
	defer client.Close()

	name := "go-sdk-big-step-" + integrationSuffix("big-step")
	report := bigPayload("report")
	must[*FlowRecord](t)(NewQueueClient(client).Queue(name).Enqueue(ctx, name+"-1", "a topic", CreateOptions{}))
	jobs := must[[]ClaimedItem](t)(client.ClaimJobs(ctx, ClaimDueOptions{
		Type: name, State: "queued", Worker: "go-sdk-big-step-worker", IncludeState: true,
	}))
	requireLen(t, jobs, 1)

	written, _, err := client.Step(ctx, jobs[0], "write", func() (any, error) { return report, nil }, "written")
	if err != nil {
		t.Fatal(err)
	}
	_, again, err := client.Step(ctx, written, "write", func() (any, error) {
		return nil, errors.New("the step ran again")
	}, "written")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(again, any(report)) {
		t.Fatalf("result is a %T; want the whole report", again)
	}
}
