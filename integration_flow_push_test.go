//go:build integration

package ferricstore

import (
	"context"
	"errors"
	"sort"
	"testing"
	"time"
)

func createQueuedFlows(t *testing.T, ctx context.Context, client *Client, typeName, runID string, names ...string) []string {
	t.Helper()
	ids := make([]string, 0, len(names))
	now := time.Now().UnixMilli()
	for index, name := range names {
		id := typeName + ":" + name + ":" + runID
		requireValue(t, must[*FlowRecord](t)(client.Create(ctx, CreateOptions{
			ID: id, Type: typeName, State: "queued", PartitionKey: "tenant:" + runID,
			NowMS: now + int64(index), RunAtMS: now, ReturnRecord: true,
		})))
		ids = append(ids, id)
	}
	return ids
}

func claimedIDs(jobs []ClaimedItem) []string {
	ids := make([]string, 0, len(jobs))
	for _, job := range jobs {
		ids = append(ids, job.ID)
	}
	sort.Strings(ids)
	return ids
}

func TestIntegrationCompleteAndClaim(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	client := integrationDirectClient(JSONCodec{})
	defer client.Close()

	runID := integrationSuffix("complete-claim")
	typeName := "go-sdk-complete-claim-" + runID
	ids := createQueuedFlows(t, ctx, client, typeName, runID, "a", "b", "c")
	claim := ClaimDueOptions{
		Type: typeName, State: "queued", Worker: "go-sdk-cc", PartitionKey: "tenant:" + runID, LeaseMS: 30_000, Limit: 2,
	}
	first := must[[]ClaimedItem](t)(client.ClaimJobs(ctx, claim))
	requireLen(t, first, 2)

	result, err := client.CompleteAndClaim(ctx, CompleteAndClaimOptions{
		Complete: CompleteManyOptions{Items: first},
		Claim:    claim,
	})
	if err != nil {
		t.Fatalf("CompleteAndClaim: %v (result %+v)", err, result)
	}
	if result.Completed != 2 || len(result.Claimed) != 1 {
		t.Fatalf("result = %+v, want 2 completed and 1 claimed", result)
	}
	completed := append(claimedIDs(first), result.Claimed[0].ID)
	sort.Strings(completed)
	if want := append([]string(nil), ids...); !equalStrings(completed, want) {
		t.Fatalf("flows seen = %v, want %v", completed, want)
	}
	for _, job := range first {
		record := must[*FlowRecord](t)(client.Get(ctx, job.ID, job.PartitionKey, nil))
		if record == nil || record.State != "completed" {
			t.Fatalf("flow %s after CompleteAndClaim = %+v, want completed", job.ID, record)
		}
	}

	// Completing the last job with nothing left to claim.
	last, err := client.CompleteAndClaim(ctx, CompleteAndClaimOptions{
		Complete: CompleteManyOptions{Items: result.Claimed},
		Claim:    claim,
	})
	if err != nil || last.Completed != 1 || len(last.Claimed) != 0 {
		t.Fatalf("last CompleteAndClaim = %+v, %v", last, err)
	}
	if native, ok := client.exec.(*NativeExecutor); ok {
		if err := native.ensureConnectedLocked(ctx); err == nil {
			native.mu.Lock()
			fused := native.advertisesCompactCodecLocked(nativeOpFlowCompleteAndClaim, nativeCodecFlowCompleteAndClaim)
			native.mu.Unlock()
			if !fused {
				t.Fatal("ferricstore2 did not advertise fused FLOW.COMPLETE_AND_CLAIM")
			}
			recordIntegrationCommand([]any{"FLOW.COMPLETE_AND_CLAIM"})
			t.Logf("FLOW.COMPLETE_AND_CLAIM fused: %t", fused)
		}
	}
}

func TestIntegrationPushSubscription(t *testing.T) {
	if integrationUsesHTTP() {
		t.Skip("push subscriptions require the native protocol")
	}
	ctx, cancel := integrationContext(t)
	defer cancel()
	client := integrationDirectClient(JSONCodec{})
	defer client.Close()

	runID := integrationSuffix("push")
	typeName := "go-sdk-push-" + runID
	subscription, err := client.OpenPushSubscription(ctx, PushSubscriptionOptions{
		Claim: ClaimDueOptions{
			Type: typeName, State: "queued", Worker: "go-sdk-push", PartitionKey: "tenant:" + runID, LeaseMS: 30_000,
		},
		InitialCredits: 2,
		MaxBatch:       2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = subscription.Close(context.Background()) }()

	ids := createQueuedFlows(t, ctx, client, typeName, runID, "a", "b", "c")
	var received []ClaimedItem
	for len(received) < 2 {
		batch := nextPushBatch(t, ctx, subscription, 5*time.Second)
		received = append(received, batch...)
	}
	if len(received) != 2 {
		t.Fatalf("received %d jobs on 2 credits", len(received))
	}
	if batch := nextPushBatchOrNil(ctx, subscription, 300*time.Millisecond); batch != nil {
		t.Fatalf("server pushed %v past its credits", claimedIDs(batch))
	}
	if err := subscription.GrantCredits(ctx, 1); err != nil {
		t.Fatal(err)
	}
	received = append(received, nextPushBatch(t, ctx, subscription, 5*time.Second)...)
	if got := claimedIDs(received); !equalStrings(got, ids) {
		t.Fatalf("pushed %v, want %v", got, ids)
	}
	if _, err := client.CompleteMany(ctx, CompleteManyOptions{Items: received}); err != nil {
		t.Fatal(err)
	}
	if err := subscription.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := subscription.Next(ctx); !errors.Is(err, ErrFlowPushClosed) {
		t.Fatalf("Next after Close = %v, want ErrFlowPushClosed", err)
	}
}

func nextPushBatch(t *testing.T, ctx context.Context, subscription *FlowPushSubscription, wait time.Duration) []ClaimedItem {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	batch, err := subscription.Next(waitCtx)
	if err != nil {
		t.Fatalf("waiting for a pushed batch: %v", err)
	}
	return batch
}

func nextPushBatchOrNil(ctx context.Context, subscription *FlowPushSubscription, wait time.Duration) []ClaimedItem {
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	batch, err := subscription.Next(waitCtx)
	if err != nil {
		return nil
	}
	return batch
}

func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
