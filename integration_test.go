//go:build integration

package ferricstore

import (
	"context"
	"testing"
)

type claimedFlow struct {
	id             string
	partitionKey   string
	createdEventID string
	job            ClaimedItem
}

func assertBatchFlowCommands(t *testing.T, ctx context.Context, client *Client, typeName, runID string, now int64) {
	t.Helper()

	partition := "go-sdk:batch:" + runID + ":partition"
	_ = must[[]FlowRecord](t)(client.CreateMany(ctx, CreateManyOptions{
		PartitionKey: partition,
		Type:         typeName,
		State:        "batch",
		RunAtMS:      now,
		NowMS:        now,
		Idempotent:   Bool(true),
		Items: []CreateItem{
			{ID: "go-sdk:batch:" + runID + ":a", Payload: map[string]any{"n": 1}},
			{ID: "go-sdk:batch:" + runID + ":b", Payload: map[string]any{"n": 2}},
		},
	}))
	jobs := claimMany(t, ctx, client, typeName, "batch", partition, "go-sdk-batch-worker", now, 2)
	requireLen(t, jobs, 2)
}

func assertSearchCommands(t *testing.T, ctx context.Context, client *Client, typeName, runID string, now int64) {
	t.Helper()

	partition := "go-sdk:search:" + runID + ":partition"
	id := "go-sdk:search:" + runID
	marker := "marker-" + runID
	_ = must[*FlowRecord](t)(client.Create(ctx, CreateOptions{
		ID:           id,
		Type:         typeName,
		State:        "searchable",
		PartitionKey: partition,
		Payload:      map[string]any{"kind": "search"},
		Attributes:   map[string]any{"search_marker": marker},
		Idempotent:   Bool(true),
		RunAtMS:      now,
		NowMS:        now,
	}))

	records := waitForFlowQueryRecord(t, ctx, id, func() ([]FlowRecord, error) {
		return client.Search(ctx, SearchOptions{
			Type:         typeName,
			State:        "searchable",
			PartitionKey: partition,
			Count:        Int(10),
			Attributes:   map[string]any{"search_marker": marker},
		})
	})
	if !hasRecordID(records, id) {
		t.Fatalf("FLOW.SEARCH = %#v", records)
	}
}

func assertSingleMutationCommands(t *testing.T, ctx context.Context, client *Client, typeName, runID string, now int64) {
	t.Helper()

	transition := createAndClaim(t, ctx, client, typeName, runID, "transition", "queued", now, 30_000)
	_ = must[*FlowRecord](t)(client.ExtendLease(ctx, transition.id, transition.job.LeaseToken, transition.job.FencingToken, 30_000, transition.partitionKey))
	_ = must[*FlowRecord](t)(client.Transition(ctx, TransitionOptions{ID: transition.id, FromState: transition.job.State, ToState: "ready", LeaseToken: transition.job.LeaseToken, FencingToken: transition.job.FencingToken, PartitionKey: transition.partitionKey, Payload: map[string]any{"step": "ready"}, RunAtMS: now, NowMS: now}))
	ready := claimOne(t, ctx, client, typeName, "ready", transition.partitionKey, "go-sdk-ready-worker", now+1, 30_000)
	_ = must[*FlowRecord](t)(client.Complete(ctx, CompleteOptions{ID: ready.ID, LeaseToken: ready.LeaseToken, FencingToken: ready.FencingToken, PartitionKey: ready.PartitionKey, Result: map[string]any{"ok": true}}))

	retry := createAndClaim(t, ctx, client, typeName, runID, "retry", "queued", now, 30_000)
	_ = must[*FlowRecord](t)(client.Retry(ctx, RetryOptions{ID: retry.id, LeaseToken: retry.job.LeaseToken, FencingToken: retry.job.FencingToken, PartitionKey: retry.partitionKey, Error: map[string]any{"retry": true}, RunAtMS: now, NowMS: now}))
	retried := claimOne(t, ctx, client, typeName, "queued", retry.partitionKey, "go-sdk-retry-worker", now+1, 30_000)
	_ = must[*FlowRecord](t)(client.Complete(ctx, CompleteOptions{ID: retried.ID, LeaseToken: retried.LeaseToken, FencingToken: retried.FencingToken, PartitionKey: retried.PartitionKey}))

	failed := createAndClaim(t, ctx, client, typeName, runID, "fail", "queued", now, 30_000)
	_ = must[*FlowRecord](t)(client.Fail(ctx, FailOptions{ID: failed.id, LeaseToken: failed.job.LeaseToken, FencingToken: failed.job.FencingToken, PartitionKey: failed.partitionKey, Error: map[string]any{"failed": true}}))
	if record := must[*FlowRecord](t)(client.Get(ctx, failed.id, failed.partitionKey, nil)); record == nil || record.State != "failed" {
		t.Fatalf("failed record = %#v", record)
	}
	_ = waitForFlowQueryRecord(t, ctx, failed.id, func() ([]FlowRecord, error) {
		return client.Failures(ctx, typeName, ReadOptions{PartitionKey: failed.partitionKey, Count: Int(20)})
	})

	cancelled := createAndClaim(t, ctx, client, typeName, runID, "cancel", "queued", now, 30_000)
	_ = must[*FlowRecord](t)(client.Cancel(ctx, CancelOptions{ID: cancelled.id, LeaseToken: cancelled.job.LeaseToken, FencingToken: cancelled.job.FencingToken, PartitionKey: cancelled.partitionKey, Reason: map[string]any{"cancelled": true}}))
	if record := must[*FlowRecord](t)(client.Get(ctx, cancelled.id, cancelled.partitionKey, nil)); record == nil || record.State != "cancelled" {
		t.Fatalf("cancelled record = %#v", record)
	}
	_ = waitForFlowQueryRecord(t, ctx, cancelled.id, func() ([]FlowRecord, error) {
		return client.Terminals(ctx, typeName, ReadOptions{PartitionKey: cancelled.partitionKey, Count: Int(50)})
	})
}

func assertFusedWorkflowCommands(t *testing.T, ctx context.Context, client *Client, typeName, runID string, now int64) {
	t.Helper()

	partition := "go-sdk:fused:" + runID + ":partition"
	startID := "go-sdk:fused-start:" + runID
	startOptions := StartAndClaimOptions{
		ID:           startID,
		Type:         typeName,
		InitialState: "step-a",
		Worker:       "go-sdk-fused-worker",
		PartitionKey: partition,
		Payload:      map[string]any{"step": "a"},
		StateMeta:    map[string]any{"version": "1"},
		NowMS:        now,
	}
	started := must[*FlowRecord](t)(client.StartAndClaim(ctx, startOptions))
	if started == nil || started.ID != startOptions.ID || started.RunState != "step-a" {
		t.Fatalf("FLOW.START_AND_CLAIM = %#v", started)
	}
	if flowStateMetaValue(started, "step-a", "version") != "1" {
		t.Fatalf("FLOW.START_AND_CLAIM state_meta = %#v", started)
	}

	indexed := waitForFlowQueryRecord(t, ctx, startOptions.ID, func() ([]FlowRecord, error) {
		return client.Search(ctx, SearchOptions{
			Type:         typeName,
			PartitionKey: partition,
			Count:        Int(10),
			StateMeta:    map[string]map[string]any{"step-a": {"version": "1"}},
		})
	})
	if !hasRecordID(indexed, startOptions.ID) {
		t.Fatalf("FLOW.SEARCH state_meta = %#v", indexed)
	}

	stepOptions := StepContinueOptions{
		ID:           started.ID,
		LeaseToken:   started.LeaseToken,
		FromState:    "step-a",
		ToState:      "step-b",
		FencingToken: started.FencingToken,
		Worker:       "go-sdk-fused-worker",
		PartitionKey: partition,
		Payload:      map[string]any{"step": "b"},
		StateMeta:    map[string]any{"version": "2"},
		NowMS:        now + 1,
	}
	continued := must[*FlowRecord](t)(client.StepContinue(ctx, stepOptions))
	if continued == nil || continued.RunState != "step-b" {
		t.Fatalf("FLOW.STEP_CONTINUE = %#v", continued)
	}
	if flowStateMetaValue(continued, "step-b", "version") != "2" {
		t.Fatalf("FLOW.STEP_CONTINUE state_meta = %#v", continued)
	}
	_ = must[*FlowRecord](t)(client.Complete(ctx, CompleteOptions{ID: continued.ID, LeaseToken: continued.LeaseToken, FencingToken: continued.FencingToken, PartitionKey: continued.PartitionKey, Result: map[string]any{"done": true}}))

	runIDPrefix := "go-sdk:fused-run:" + runID
	if err := client.RunStepsMany(ctx, RunStepsManyOptions{
		Type:         typeName,
		States:       []string{"bulk-a", "bulk-b", "bulk-done"},
		Worker:       "go-sdk-fused-run-worker",
		PartitionKey: partition,
		NowMS:        now + 2,
		Result:       map[string]any{"bulk": true},
		Items: []RunStepsItem{
			{ID: runIDPrefix + ":a"},
			{ID: runIDPrefix + ":b"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{runIDPrefix + ":a", runIDPrefix + ":b"} {
		record := must[*FlowRecord](t)(client.Get(ctx, id, partition, nil))
		if record == nil || record.State != "completed" || record.RunState != "bulk-done" {
			t.Fatalf("FLOW.RUN_STEPS_MANY record %s = %#v", id, record)
		}
	}
}

func assertManyMutationCommands(t *testing.T, ctx context.Context, client *Client, typeName, runID string, now int64) {
	t.Helper()

	transitionPartition := "go-sdk:many:" + runID + ":partition"
	createManyState(t, ctx, client, typeName, transitionPartition, "many-transition", runID, "many", now)
	manyJobs := claimMany(t, ctx, client, typeName, "many-transition", transitionPartition, "go-sdk-many-worker", now, 2)
	_ = must[[]FlowRecord](t)(client.TransitionMany(ctx, TransitionManyOptions{PartitionKey: transitionPartition, FromState: manyJobs[0].State, ToState: "many-complete", Items: fencedItems(manyJobs), NowMS: now}))
	completeJobs := claimMany(t, ctx, client, typeName, "many-complete", transitionPartition, "go-sdk-many-worker", now+1, 2)
	requireLen(t, completeJobs, 2)

	retryPartition := "go-sdk:retry-many:" + runID + ":partition"
	createManyState(t, ctx, client, typeName, retryPartition, "retry-many", runID, "retry-many", now)
	retryJobs := claimMany(t, ctx, client, typeName, "retry-many", retryPartition, "go-sdk-retry-many-worker", now, 2)
	_ = must[[]FlowRecord](t)(client.RetryMany(ctx, RetryManyOptions{PartitionKey: retryPartition, Items: retryJobs, Error: map[string]any{"retry": "many"}, RunAtMS: now, NowMS: now}))
	retryAgain := claimMany(t, ctx, client, typeName, "retry-many", retryPartition, "go-sdk-retry-many-worker", now+1, 2)
	_ = must[[]FlowRecord](t)(client.FailMany(ctx, FailManyOptions{PartitionKey: retryPartition, Items: retryAgain, Error: map[string]any{"done": true}}))

	completePartition := "go-sdk:complete-many:" + runID + ":partition"
	createManyState(t, ctx, client, typeName, completePartition, "complete-many", runID, "complete-many", now)
	manyCompleteJobs := claimMany(t, ctx, client, typeName, "complete-many", completePartition, "go-sdk-complete-many-worker", now, 2)
	_ = must[[]FlowRecord](t)(client.CompleteMany(ctx, CompleteManyOptions{PartitionKey: completePartition, Items: manyCompleteJobs, Result: map[string]any{"done": true}}))

	cancelPartition := "go-sdk:cancel-many:" + runID + ":partition"
	createManyState(t, ctx, client, typeName, cancelPartition, "cancel-many", runID, "cancel-many", now)
	cancelRecords := make([]*FlowRecord, 0, 2)
	for _, suffix := range []string{"a", "b"} {
		id := "go-sdk:cancel-many:" + runID + ":" + suffix
		cancelRecords = append(cancelRecords, must[*FlowRecord](t)(client.Get(ctx, id, cancelPartition, nil)))
	}
	cancelItems := make([]FencedItem, 0, len(cancelRecords))
	for _, record := range cancelRecords {
		cancelItems = append(cancelItems, FencedItem{
			ID:           record.ID,
			PartitionKey: record.PartitionKey,
			FencingToken: record.FencingToken,
		})
	}
	_ = must[[]FlowRecord](t)(client.CancelMany(ctx, CancelManyOptions{
		PartitionKey: cancelPartition,
		Items:        cancelItems,
		Reason:       map[string]any{"cancelled": true},
	}))
	for _, record := range cancelRecords {
		updated := must[*FlowRecord](t)(client.Get(ctx, record.ID, cancelPartition, nil))
		if updated == nil || updated.State != "cancelled" {
			t.Fatalf("FLOW.CANCEL_MANY record = %#v", updated)
		}
	}
}

func assertRepairIndexAndRewindCommands(t *testing.T, ctx context.Context, client *Client, typeName, runID string, now int64) {
	t.Helper()

	reclaimID := "go-sdk:reclaim:" + runID
	reclaimPartition := reclaimID + ":partition"
	_ = must[*FlowRecord](t)(client.Create(ctx, CreateOptions{ID: reclaimID, Type: typeName, State: "reclaim", PartitionKey: reclaimPartition, RunAtMS: 1_000, NowMS: 1_000}))
	_ = claimOne(t, ctx, client, typeName, "reclaim", reclaimPartition, "go-sdk-reclaim-initial", 1_000, 10)
	reclaimed := must[[]ClaimedItem](t)(client.ReclaimJobs(ctx, ReclaimOptions{Type: typeName, Worker: "go-sdk-reclaim-worker", PartitionKey: reclaimPartition, LeaseMS: 30_000, Limit: 1, NowMS: 2_000}))
	requireLen(t, reclaimed, 1)
	_ = must[*FlowRecord](t)(client.Complete(ctx, CompleteOptions{ID: reclaimed[0].ID, LeaseToken: reclaimed[0].LeaseToken, FencingToken: reclaimed[0].FencingToken, PartitionKey: reclaimed[0].PartitionKey}))

	stuckID := "go-sdk:stuck:" + runID
	stuckPartition := stuckID + ":partition"
	_ = must[*FlowRecord](t)(client.Create(ctx, CreateOptions{ID: stuckID, Type: typeName, State: "stuck", PartitionKey: stuckPartition, RunAtMS: 1_000, NowMS: 1_000}))
	stuck := claimOne(t, ctx, client, typeName, "stuck", stuckPartition, "go-sdk-stuck-worker", 1_000, 60_000)
	stuckRecords := waitForFlowQueryRecord(t, ctx, stuckID, func() ([]FlowRecord, error) {
		return client.Stuck(ctx, typeName, stuckPartition, Int(10), Int64(1), Int64(120_000))
	})
	if !hasRecordID(stuckRecords, stuckID) {
		t.Fatalf("FLOW.STUCK = %#v", stuckRecords)
	}
	_ = must[*FlowRecord](t)(client.Complete(ctx, CompleteOptions{ID: stuck.ID, LeaseToken: stuck.LeaseToken, FencingToken: stuck.FencingToken, PartitionKey: stuck.PartitionKey}))

	parentID := "go-sdk:parent:" + runID
	parentPartition := parentID + ":partition"
	_ = must[*FlowRecord](t)(client.Create(ctx, CreateOptions{ID: parentID, Type: typeName, State: "dispatch", PartitionKey: parentPartition, RootFlowID: "root:" + runID, CorrelationID: "corr:" + runID, Idempotent: Bool(true)}))
	parent := must[*FlowRecord](t)(client.Get(ctx, parentID, parentPartition, nil))
	_ = must[any](t)(client.SpawnChildren(ctx, SpawnChildrenOptions{
		ID:           parentID,
		PartitionKey: parentPartition,
		FencingToken: &parent.FencingToken,
		GroupID:      "fanout",
		Wait:         "any",
		WaitState:    "waiting_children",
		Success:      "children_done",
		Failure:      "children_failed",
		FromState:    "dispatch",
		Children:     []ChildSpec{{ID: "go-sdk:child:" + runID + ":a", Type: typeName, Payload: map[string]any{"child": "a"}}, {ID: "go-sdk:child:" + runID + ":b", Type: typeName, Payload: map[string]any{"child": "b"}}},
	}))
	childID := "go-sdk:child:" + runID + ":a"
	_ = waitForFlowQueryRecord(t, ctx, childID, func() ([]FlowRecord, error) {
		return client.ByParent(ctx, parentID, ReadOptions{PartitionKey: parentPartition, Count: Int(20)})
	})
	_ = waitForFlowQueryRecord(t, ctx, parentID, func() ([]FlowRecord, error) {
		return client.ByRoot(ctx, "root:"+runID, ReadOptions{PartitionKey: parentPartition, Count: Int(20)})
	})
	_ = waitForFlowQueryRecord(t, ctx, parentID, func() ([]FlowRecord, error) {
		return client.ByCorrelation(ctx, "corr:"+runID, ReadOptions{PartitionKey: parentPartition, Count: Int(20)})
	})

	rewind := createAndClaim(t, ctx, client, typeName, runID, "rewind", "queued", now, 30_000)
	flushHistoryProjectorForRewind(t, ctx, client, rewind)
	_ = must[*FlowRecord](t)(client.Complete(ctx, CompleteOptions{ID: rewind.id, LeaseToken: rewind.job.LeaseToken, FencingToken: rewind.job.FencingToken, PartitionKey: rewind.partitionKey}))
	if rewound := must[*FlowRecord](t)(client.Rewind(ctx, RewindOptions{ID: rewind.id, PartitionKey: rewind.partitionKey, ExpectState: "completed", ToEvent: rewind.createdEventID, ReturnRecord: true})); rewound == nil || rewound.State != "queued" {
		t.Fatalf("FLOW.REWIND = %#v", rewound)
	}
}

func createManyState(t *testing.T, ctx context.Context, client *Client, typeName, partition, state, runID, name string, now int64) {
	t.Helper()
	_ = must[[]FlowRecord](t)(client.CreateMany(ctx, CreateManyOptions{
		PartitionKey: partition,
		Type:         typeName,
		State:        state,
		RunAtMS:      now,
		NowMS:        now,
		Items: []CreateItem{
			{ID: "go-sdk:" + name + ":" + runID + ":a"},
			{ID: "go-sdk:" + name + ":" + runID + ":b"},
		},
	}))
}
