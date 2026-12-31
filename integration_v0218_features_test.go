//go:build integration

package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

func createInStates(t *testing.T, ctx context.Context, client *Client, partition string, apart time.Duration, states ...string) (string, []string) {
	t.Helper()
	flowType := "go-pstate-" + integrationSuffix("s")
	now := time.Now()
	ids := make([]string, len(states))
	for index, state := range states {
		ids[index] = fmt.Sprintf("%s-%d-%s", flowType, index, state)
		due := now.Add(-apart * time.Duration(len(states)-index)).UnixMilli()
		if _, err := client.Create(ctx, CreateOptions{
			ID:           ids[index],
			Type:         flowType,
			State:        state,
			PartitionKey: partition,
			RunAtMS:      due,
		}); err != nil {
			t.Fatal(err)
		}
	}
	return flowType, ids
}

func TestIntegrationPreferStatesClaimCompletePushAndWorkflow(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	client := integrationDirectClient(JSONCodec{})
	defer client.Close()

	// 1. PreferStates orders preferred states ahead of older non-preferred states.
	partition := "pstate-part-" + integrationSuffix("p")
	flowType, _ := createInStates(t, ctx, client, partition, 100*time.Millisecond, "letter", "ink", "draw")
	jobs := must[[]ClaimedItem](t)(client.ClaimJobs(ctx, ClaimDueOptions{
		Type:         flowType,
		Worker:       "artist-1",
		PartitionKey: partition,
		Limit:        3,
		IncludeState: true,
		PreferStates: []string{"draw", "ink"},
	}))
	requireLen(t, jobs, 3)
	gotStates := []string{jobs[0].RunState, jobs[1].RunState, jobs[2].RunState}
	if !reflect.DeepEqual(gotStates, []string{"draw", "ink", "letter"}) {
		t.Fatalf("claimed state order = %v, want [draw ink letter]", gotStates)
	}

	// 2. Shared PreferWindowMS prevents starvation of older non-preferred states.
	for window, wantFirst := range map[int64]string{5000: "letter", 5001: "draw"} {
		ft, _ := createInStates(t, ctx, client, partition, 5*time.Second, "letter", "draw")
		recs := must[[]FlowRecord](t)(client.ClaimDue(ctx, ClaimDueOptions{
			Type:           ft,
			Worker:         "artist-1",
			PartitionKey:   partition,
			States:         []string{"letter", "draw"},
			PreferStates:   []string{"draw"},
			PreferWindowMS: window,
			Limit:          1,
		}))
		requireLen(t, recs, 1)
		if recs[0].RunState != wantFirst {
			t.Fatalf("window %d took %q first, want %q", window, recs[0].RunState, wantFirst)
		}
	}

	// 3. With both PreferPartitions and PreferStates, partition wins over state.
	comboType := "go-pcombo-" + integrationSuffix("c")
	pA, pB := comboType+"-a", comboType+"-b"
	now := time.Now()
	for _, spec := range []struct {
		id, part, state string
		offset          time.Duration
	}{
		{comboType + "-1", pB, "draw", -300 * time.Millisecond},
		{comboType + "-2", pA, "letter", -200 * time.Millisecond},
		{comboType + "-3", pA, "draw", -100 * time.Millisecond},
	} {
		if _, err := client.Create(ctx, CreateOptions{
			ID: spec.id, Type: comboType, State: spec.state, PartitionKey: spec.part, RunAtMS: now.Add(spec.offset).UnixMilli(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	comboJobs := must[[]ClaimedItem](t)(client.ClaimJobs(ctx, ClaimDueOptions{
		Type:             comboType,
		Worker:           "artist-1",
		PartitionKeys:    []string{pA, pB},
		PreferPartitions: []string{pA},
		PreferStates:     []string{"draw"},
		IncludeState:     true,
		Limit:            3,
	}))
	requireLen(t, comboJobs, 3)
	gotCombo := []string{
		comboJobs[0].PartitionKey + ":" + comboJobs[0].RunState,
		comboJobs[1].PartitionKey + ":" + comboJobs[1].RunState,
		comboJobs[2].PartitionKey + ":" + comboJobs[2].RunState,
	}
	wantCombo := []string{pA + ":draw", pA + ":letter", pB + ":draw"}
	if !reflect.DeepEqual(gotCombo, wantCombo) {
		t.Fatalf("partition+state order = %v, want %v", gotCombo, wantCombo)
	}

	// 4. CompleteAndClaim with PreferStates.
	cacType, _ := createInStates(t, ctx, client, partition, 100*time.Millisecond, "letter", "draw", "ink")
	first := must[[]ClaimedItem](t)(client.ClaimJobs(ctx, ClaimDueOptions{
		Type: cacType, State: "letter", Worker: "artist-1", PartitionKey: partition, Limit: 1,
	}))
	requireLen(t, first, 1)
	cacRes, err := client.CompleteAndClaim(ctx, CompleteAndClaimOptions{
		Complete: CompleteManyOptions{Items: first},
		Claim: ClaimDueOptions{
			Type:         cacType,
			Worker:       "artist-1",
			PartitionKey: partition,
			PreferStates: []string{"ink", "draw"},
			IncludeState: true,
			Limit:        2,
		},
		NoFallback: !integrationUsesHTTP(),
	})
	if err != nil || cacRes.Completed != 1 || len(cacRes.Claimed) != 2 {
		t.Fatalf("CompleteAndClaim = (%+v, %v)", cacRes, err)
	}
	if cacRes.Claimed[0].RunState != "ink" || cacRes.Claimed[1].RunState != "draw" {
		t.Fatalf("CompleteAndClaim order = [%s, %s], want [ink, draw]", cacRes.Claimed[0].RunState, cacRes.Claimed[1].RunState)
	}

	// 5. WorkflowWorker with PreferStates.
	wfType := "go-wf-pstate-" + integrationSuffix("w")
	wfPart := wfType + "-part"
	var orderMu sync.Mutex
	var wfOrder []string
	wf := NewWorkflowClient(client).Workflow(wfType, "letter").
		State("letter", func(_ context.Context, w WorkflowContext) (Outcome, error) {
			orderMu.Lock()
			wfOrder = append(wfOrder, "letter:"+w.ID())
			orderMu.Unlock()
			return CompleteWith("ok"), nil
		}).
		State("draw", func(_ context.Context, w WorkflowContext) (Outcome, error) {
			orderMu.Lock()
			wfOrder = append(wfOrder, "draw:"+w.ID())
			orderMu.Unlock()
			return CompleteWith("ok"), nil
		})
	if _, err := client.Create(ctx, CreateOptions{ID: wfType + "-1", Type: wfType, State: "letter", PartitionKey: wfPart, RunAtMS: now.Add(-200 * time.Millisecond).UnixMilli()}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Create(ctx, CreateOptions{ID: wfType + "-2", Type: wfType, State: "draw", PartitionKey: wfPart, RunAtMS: now.Add(-100 * time.Millisecond).UnixMilli()}); err != nil {
		t.Fatal(err)
	}
	wfWorker := wf.Worker("artist-wf", nil, WorkerOptions{
		PartitionKey: wfPart,
		BatchSize:    1,
		PreferStates: []string{"draw"},
	})
	for range 2 {
		if _, err := wfWorker.RunOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(wfOrder, []string{"draw:" + wfType + "-2", "letter:" + wfType + "-1"}) {
		t.Fatalf("WorkflowWorker prefer_states order = %v", wfOrder)
	}

	// 6. Push subscription with PreferStates and live UpdatePreferences (native only).
	if !integrationUsesHTTP() {
		pushType, _ := createInStates(t, ctx, client, partition, 100*time.Millisecond, "letter", "draw")
		sub, err := client.OpenPushSubscription(ctx, PushSubscriptionOptions{
			Claim: ClaimDueOptions{
				Type:         pushType,
				Worker:       "push-artist",
				PartitionKey: partition,
				PreferStates: []string{"draw"},
				IncludeState: true,
			},
			InitialCredits: 1,
			MaxBatch:       1,
		})
		if err != nil {
			t.Fatal(err)
		}
		batch := must[[]ClaimedItem](t)(sub.Next(ctx))
		requireLen(t, batch, 1)
		if batch[0].RunState != "draw" {
			t.Fatalf("push PreferStates delivered %q, want draw", batch[0].RunState)
		}
		if err := sub.UpdatePreferences(ctx, nil, []string{"letter"}); err != nil {
			t.Fatal(err)
		}
		if err := sub.GrantCredits(ctx, 1); err != nil {
			t.Fatal(err)
		}
		batch2 := must[[]ClaimedItem](t)(sub.Next(ctx))
		requireLen(t, batch2, 1)
		if batch2[0].RunState != "letter" {
			t.Fatalf("push after UpdatePreferences delivered %q, want letter", batch2[0].RunState)
		}
		if err := sub.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestIntegrationWorkerHeartbeatAndWorkerPool(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	client := integrationClient(JSONCodec{})
	defer client.Close()

	pool := "go-pool-" + integrationSuffix("hb")
	keys := []string{"p0", "p1", "p2", "p3", "p4", "p5", "p6", "p7"}

	hb1, err := client.WorkerHeartbeat(ctx, WorkerHeartbeatOptions{
		Pool: pool, Worker: "w1", PartitionKeys: keys, TTLMS: 15_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	if hb1.Workers != 1 || hb1.Epoch <= 0 || !reflect.DeepEqual(hb1.AssignedPartitions, keys) {
		t.Fatalf("single worker heartbeat = %+v", hb1)
	}

	hb2, err := client.WorkerHeartbeat(ctx, WorkerHeartbeatOptions{
		Pool: pool, Worker: "w2", PartitionKeys: keys, TTLMS: 15_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	hb1After, err := client.WorkerHeartbeat(ctx, WorkerHeartbeatOptions{
		Pool: pool, Worker: "w1", PartitionKeys: keys, TTLMS: 15_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	if hb2.Workers != 2 || hb1After.Workers != 2 || hb2.Epoch != hb1After.Epoch {
		t.Fatalf("two-worker split = hb1:%+v hb2:%+v", hb1After, hb2)
	}
	combined := append(append([]string(nil), hb1After.AssignedPartitions...), hb2.AssignedPartitions...)
	sort.Strings(combined)
	if !reflect.DeepEqual(combined, keys) {
		t.Fatalf("union of assigned partitions = %v, want %v", combined, keys)
	}

	listed, err := client.ListWorkers(ctx, pool, ListWorkersOptions{Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if listed.Count != 2 || len(listed.Workers) != 2 || listed.Epoch != hb2.Epoch {
		t.Fatalf("ListWorkers = %+v", listed)
	}
	var totalAssigned int64
	for _, member := range listed.Workers {
		if member.ExpiresInMS <= 0 {
			t.Fatalf("unexpected ExpiresInMS in %+v", member)
		}
		totalAssigned += member.Assigned
	}
	if totalAssigned != int64(len(keys)) {
		t.Fatalf("sum of assigned = %d, want %d", totalAssigned, len(keys))
	}

	// w2 leaves -> w1 immediately takes over all 8 partitions.
	if err := client.WorkerLeave(ctx, pool, "w2"); err != nil {
		t.Fatal(err)
	}
	hb1Solo, err := client.WorkerHeartbeat(ctx, WorkerHeartbeatOptions{
		Pool: pool, Worker: "w1", PartitionKeys: keys, TTLMS: 15_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	if hb1Solo.Workers != 1 || !reflect.DeepEqual(hb1Solo.AssignedPartitions, keys) {
		t.Fatalf("after w2 leave, w1 heartbeat = %+v", hb1Solo)
	}
	if err := client.WorkerLeave(ctx, pool, "w1"); err != nil {
		t.Fatal(err)
	}
	empty, err := client.ListWorkers(ctx, pool, ListWorkersOptions{})
	if err != nil || empty.Count != 0 || len(empty.Workers) != 0 {
		t.Fatalf("ListWorkers after both left = (%+v, %v)", empty, err)
	}

	// QueueWorker opt-in WorkerPool lifecycle: heartbeat on start, claim preferred, clean leave on Drain.
	workerPool := "go-qpool-" + integrationSuffix("w")
	flowType := "go-qpool-type-" + integrationSuffix("t")
	pKeys := []string{flowType + "-a", flowType + "-b"}
	if _, err := client.Create(ctx, CreateOptions{ID: flowType + "-1", Type: flowType, PartitionKey: pKeys[0]}); err != nil {
		t.Fatal(err)
	}
	doneJob := make(chan string, 1)
	handle := NewQueueClient(client).Queue(flowType).Worker("pool-worker", func(_ context.Context, job FlowRecord) error {
		doneJob <- job.ID
		return nil
	}, WorkerOptions{
		PartitionKeys: pKeys,
		WorkerPool: &WorkerPoolOptions{
			Pool:          workerPool,
			PartitionKeys: pKeys,
			TTLMS:         5_000,
			Worker:        "pool-worker-1",
		},
	}).Start(ctx, 50*time.Millisecond)
	select {
	case id := <-doneJob:
		if id != flowType+"-1" {
			t.Fatalf("unexpected handled job %q", id)
		}
	case <-time.After(10 * time.Second):
		handle.Stop()
		t.Fatal("timed out waiting for WorkerPool QueueWorker to handle job")
	}
	if _, err := handle.Drain(DrainOptions{Timeout: 5 * time.Second}); err != nil {
		t.Fatalf("WorkerPool QueueWorker Drain = %v", err)
	}
	afterDrain, err := client.ListWorkers(ctx, workerPool, ListWorkersOptions{})
	if err != nil || afterDrain.Count != 0 {
		t.Fatalf("pool after QueueWorker Drain = (%+v, %v), want Count=0", afterDrain, err)
	}

	// Native PushSubscription with WorkerPool: joins pool, rotates on pool change, leaves on Close.
	if !integrationUsesHTTP() {
		pushClient := integrationDirectClient(JSONCodec{})
		defer pushClient.Close()
		pushPool := "go-pushpool-" + integrationSuffix("p")
		pushType := "go-pushpool-type-" + integrationSuffix("t")
		ppKeys := []string{pushType + "-p1", pushType + "-p2", pushType + "-p3", pushType + "-p4"}
		sub, err := pushClient.OpenPushSubscription(ctx, PushSubscriptionOptions{
			Claim: ClaimDueOptions{
				Type:          pushType,
				Worker:        "push-pool-w1",
				PartitionKeys: ppKeys,
			},
			InitialCredits: 5,
			MaxBatch:       5,
			WorkerPool: &WorkerPoolOptions{
				Pool:          pushPool,
				PartitionKeys: ppKeys,
				TTLMS:         1_200, // heartbeat every 400ms
				Worker:        "push-pool-w1",
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		initialID := sub.ID()
		// Add a peer worker to change assigned partitions and wait for rotation.
		peerHB, err := client.WorkerHeartbeat(ctx, WorkerHeartbeatOptions{
			Pool: pushPool, Worker: "push-pool-peer", PartitionKeys: ppKeys, TTLMS: 10_000,
		})
		if err != nil {
			_ = sub.Close(ctx)
			t.Fatal(err)
		}
		if len(peerHB.AssignedPartitions) > 0 {
			deadline := time.Now().Add(4 * time.Second)
			for time.Now().Before(deadline) && sub.ID() == initialID {
				time.Sleep(100 * time.Millisecond)
			}
		}
		if err := sub.Close(ctx); err != nil {
			t.Fatal(err)
		}
		_ = client.WorkerLeave(ctx, pushPool, "push-pool-peer")
		leftPool, err := client.ListWorkers(ctx, pushPool, ListWorkersOptions{})
		if err != nil || leftPool.Count != 0 {
			t.Fatalf("push pool after Close = (%+v, %v), want Count=0", leftPool, err)
		}
	}
}

func TestIntegrationFlowArchiveCommands(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	client := integrationClient(JSONCodec{})
	defer client.Close()

	status, err := client.ArchiveStatus(ctx, ArchiveStatusOptions{})
	if err != nil {
		t.Fatalf("ArchiveStatus: %v", err)
	}

	if !status.Configured {
		// Unconfigured node (e.g. standard CI without S3): verify all 5 commands
		// are recognized on v0.2.18 and ClearArchive works cleanly.
		_, err = client.ArchiveGet(ctx, "missing-archive-id", ArchiveGetOptions{})
		requireRecognizedCommandError(t, err, "FLOW.ARCHIVE.GET")
		_, err = client.ArchiveList(ctx, "missing-archive-type", ArchiveListOptions{})
		requireRecognizedCommandError(t, err, "FLOW.ARCHIVE.LIST")
		_, err = client.ArchiveRestore(ctx, "missing-archive-id", ArchiveRestoreOptions{})
		requireRecognizedCommandError(t, err, "FLOW.ARCHIVE.RESTORE")
		_, err = client.ArchiveErase(ctx, "missing-archive-id", ArchiveEraseOptions{})
		requireRecognizedCommandError(t, err, "FLOW.ARCHIVE.ERASE")

		policyType := "go-arch-unconf-" + integrationSuffix("p")
		if _, err := client.SetPolicy(ctx, policyType, PolicyOptions{Archive: "audit"}); err == nil || !strings.Contains(strings.ToLower(err.Error()), "archive") {
			t.Fatalf("SetPolicy(Archive) on unconfigured node = %v, want archive refusal", err)
		}
		cleared, err := client.SetPolicy(ctx, policyType, PolicyOptions{ClearArchive: true})
		if err != nil || cleared.Archive != "" {
			t.Fatalf("SetPolicy(ClearArchive) = (%+v, %v)", cleared, err)
		}
		return
	}

	// Configured S3 archive (live MinIO): exercise full lifecycle!
	runID := integrationSuffix("arch")
	flowType := "go-archive-" + runID
	partition := "acme-" + runID
	id1 := "inv-1-" + runID
	id2 := "inv-2-" + runID

	policy, err := client.SetPolicy(ctx, flowType, PolicyOptions{Archive: "audit"})
	if err != nil || policy.Archive != "audit" {
		t.Fatalf("SetPolicy(Archive=audit) = (%+v, %v)", policy, err)
	}
	gotPolicy, err := client.PolicyGet(ctx, flowType, "")
	if err != nil || gotPolicy.Archive != "audit" {
		t.Fatalf("PolicyGet = (%+v, %v)", gotPolicy, err)
	}

	// Create and finish two Flows with 1ms retention so the archiver packs them quickly.
	for _, item := range []struct {
		id      string
		payload map[string]any
		result  map[string]any
	}{
		{id1, map[string]any{"books": 3}, map[string]any{"status": "paid"}},
		{id2, map[string]any{"books": 5}, map[string]any{"status": "shipped"}},
	} {
		if _, err := client.Create(ctx, CreateOptions{
			ID:             item.id,
			Type:           flowType,
			State:          "draft",
			PartitionKey:   partition,
			Payload:        item.payload,
			RetentionTTLMS: Int64(1),
			Values:         map[string]any{"note": "archived-value"},
		}); err != nil {
			t.Fatal(err)
		}
		claimed := must[[]ClaimedItem](t)(client.ClaimJobs(ctx, ClaimDueOptions{
			Type: flowType, State: "draft", Worker: "arch-w1", PartitionKey: partition, Limit: 1,
		}))
		requireLen(t, claimed, 1)
		if _, err := client.Complete(ctx, CompleteOptions{
			ID:           claimed[0].ID,
			LeaseToken:   claimed[0].LeaseToken,
			FencingToken: claimed[0].FencingToken,
			PartitionKey: claimed[0].PartitionKey,
			Result:       item.result,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Wait until both Flows leave the live node (packed into S3).
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		r1, err1 := client.Get(ctx, id1, partition, nil)
		r2, err2 := client.Get(ctx, id2, partition, nil)
		if err1 == nil && err2 == nil && r1 == nil && r2 == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	// Verify Client.Get NEVER auto-falls-back to the archive.
	if live, err := client.Get(ctx, id1, partition, nil); err != nil || live != nil {
		t.Fatalf("expected live FLOW.GET to return (nil, nil) after archival, got (%+v, %v)", live, err)
	}

	// ArchiveStatus with Objects=true.
	withObjects, err := client.ArchiveStatus(ctx, ArchiveStatusOptions{Objects: true})
	if err != nil || !withObjects.Configured || len(withObjects.Objects) < 2 {
		t.Fatalf("ArchiveStatus(Objects=true) = (%+v, %v)", withObjects, err)
	}

	// ArchiveGet with History + codec decoding + ArchiveLocation.
	archived, err := client.ArchiveGet(ctx, id1, ArchiveGetOptions{PartitionKey: partition, History: 10})
	if err != nil || archived == nil {
		t.Fatalf("ArchiveGet(%s) = (%+v, %v)", id1, archived, err)
	}
	if archived.ID != id1 || archived.State != "completed" || archived.Archive.Class != "audit" || archived.Archive.Pack == "" {
		t.Fatalf("unexpected ArchivedFlow metadata: %+v", archived)
	}
	if len(archived.History) < 2 {
		t.Fatalf("expected history events on ArchiveGet, got %d", len(archived.History))
	}
	if payloadMap, ok := archived.Payload.(map[string]any); !ok || payloadMap["books"] != float64(3) {
		t.Fatalf("ArchiveGet payload = %#v, want books=3", archived.Payload)
	}
	if resultMap, ok := archived.Result.(map[string]any); !ok || resultMap["status"] != "paid" {
		t.Fatalf("ArchiveGet result = %#v, want status=paid", archived.Result)
	}
	if archived.Values["note"] != "archived-value" {
		t.Fatalf("ArchiveGet values = %#v", archived.Values)
	}

	// Missing id -> (nil, nil).
	if missing, err := client.ArchiveGet(ctx, "does-not-exist-"+runID, ArchiveGetOptions{PartitionKey: partition}); err != nil || missing != nil {
		t.Fatalf("ArchiveGet(missing) = (%+v, %v), want (nil, nil)", missing, err)
	}

	// ArchiveList & IterArchiveList.
	page, err := client.ArchiveList(ctx, flowType, ArchiveListOptions{PartitionKey: partition, Limit: 1})
	if err != nil || len(page.Flows) == 0 {
		t.Fatalf("ArchiveList(Limit=1) = (%+v, %v)", page, err)
	}
	iter := client.IterArchiveList(flowType, ArchiveListOptions{PartitionKey: partition, Limit: 1})
	var listedIDs []string
	for iter.Next(ctx) {
		listedIDs = append(listedIDs, iter.Item().ID)
	}
	if err := iter.Err(); err != nil {
		t.Fatalf("IterArchiveList err: %v", err)
	}
	if !slices.Contains(listedIDs, id1) || !slices.Contains(listedIDs, id2) {
		t.Fatalf("IterArchiveList IDs = %v, want %s and %s", listedIDs, id1, id2)
	}

	// ArchiveRestore + ErrArchiveAlreadyExists + ErrArchiveNotFound.
	restored, err := client.ArchiveRestore(ctx, id1, ArchiveRestoreOptions{
		PartitionKey:   partition,
		RetentionTTLMS: Int64(60_000),
	})
	if err != nil || restored == nil || restored.ID != id1 || restored.Archive.Class != "audit" {
		t.Fatalf("ArchiveRestore = (%+v, %v)", restored, err)
	}
	liveAgain, err := client.Get(ctx, id1, partition, nil)
	if err != nil || liveAgain == nil || liveAgain.ID != id1 {
		t.Fatalf("Get after ArchiveRestore = (%+v, %v)", liveAgain, err)
	}
	if _, err := client.ArchiveRestore(ctx, id1, ArchiveRestoreOptions{PartitionKey: partition}); !errors.Is(err, ErrArchiveAlreadyExists) {
		t.Fatalf("second ArchiveRestore = %v, want ErrArchiveAlreadyExists", err)
	}
	if _, err := client.ArchiveRestore(ctx, "no-such-flow-"+runID, ArchiveRestoreOptions{PartitionKey: partition}); !errors.Is(err, ErrArchiveNotFound) {
		t.Fatalf("ArchiveRestore(missing) = %v, want ErrArchiveNotFound", err)
	}

	// ArchiveErase: removes id1 from packs, reports Node="finished" (restored copy on node), idempotent second call.
	erased, err := client.ArchiveErase(ctx, id1, ArchiveEraseOptions{PartitionKey: partition})
	if err != nil || erased.Flows < 1 || erased.Packs < 1 || erased.Node != ArchiveEraseNodeFinished {
		t.Fatalf("ArchiveErase(%s) = (%+v, %v)", id1, erased, err)
	}
	if gone, err := client.ArchiveGet(ctx, id1, ArchiveGetOptions{PartitionKey: partition}); err != nil || gone != nil {
		t.Fatalf("ArchiveGet after ArchiveErase = (%+v, %v), want (nil, nil)", gone, err)
	}
	erasedAgain, err := client.ArchiveErase(ctx, id1, ArchiveEraseOptions{PartitionKey: partition})
	if err != nil || erasedAgain.Flows != 0 || erasedAgain.Packs != 0 {
		t.Fatalf("second ArchiveErase = (%+v, %v), want 0/0", erasedAgain, err)
	}

	// ClearArchive removes archive class cleanly.
	cleared, err := client.SetPolicy(ctx, flowType, PolicyOptions{ClearArchive: true})
	if err != nil || cleared.Archive != "" {
		t.Fatalf("SetPolicy(ClearArchive=true) = (%+v, %v)", cleared, err)
	}
	gotCleared, err := client.PolicyGet(ctx, flowType, "")
	if err != nil || gotCleared.Archive != "" {
		t.Fatalf("PolicyGet after ClearArchive = (%+v, %v)", gotCleared, err)
	}
}
