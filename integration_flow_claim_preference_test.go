//go:build integration

package ferricstore

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"
)

// requireClaimPreference skips the test on servers older than ferricstore2
// 0.2.12. They refuse the option; none may claim without it.
func requireClaimPreference(t *testing.T, ctx context.Context, client *Client) {
	t.Helper()
	_, err := client.ClaimJobs(ctx, ClaimDueOptions{
		Type: "go-none-" + integrationSuffix("prefer"), Worker: "w", PartitionKey: "ANY", PreferPartitions: []string{"p"},
	})
	if err == nil {
		return
	}
	if text := strings.ToLower(err.Error()); strings.Contains(text, "prefer_partitions") ||
		integrationUsesHTTP() && strings.Contains(text, "syntax error") {
		t.Skipf("the server cannot prefer partitions: %v", err)
	}
	t.Fatal(err)
}

// createInPartitions creates one Flow in each partition, each due after the
// one before it, and returns the partitions' names.
func createInPartitions(t *testing.T, ctx context.Context, client *Client, apart time.Duration, names ...string) (string, []string) {
	t.Helper()
	flowType := "go-prefer-" + integrationSuffix("one")
	now := time.Now()
	keys := make([]string, len(names))
	for index, name := range names {
		keys[index] = flowType + "-" + name
		due := now.Add(-apart * time.Duration(len(names)-index)).UnixMilli()
		if _, err := client.Create(ctx, CreateOptions{
			ID: keys[index] + "-flow", Type: flowType, State: "queued", PartitionKey: keys[index], RunAtMS: due,
		}); err != nil {
			t.Fatal(err)
		}
	}
	return flowType, keys
}

func takenFrom(flowType string, jobs []ClaimedItem) []string {
	names := make([]string, 0, len(jobs))
	for _, job := range jobs {
		names = append(names, strings.TrimPrefix(job.PartitionKey, flowType+"-"))
	}
	return names
}

func requireTaken(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Flows were taken from %v, want %v", got, want)
	}
}

func TestIntegrationClaimPrefersPartitions(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	client := integrationDirectClient(JSONCodec{})
	defer client.Close()
	requireClaimPreference(t, ctx, client)

	flowType, keys := createInPartitions(t, ctx, client, 100*time.Millisecond, "a", "b", "c", "d")
	claim := ClaimDueOptions{
		Type: flowType, State: "queued", Worker: "w", PartitionKey: "ANY", PreferPartitions: []string{keys[3], keys[2]},
	}
	var order []string
	for range keys {
		order = append(order, takenFrom(flowType, must[[]ClaimedItem](t)(client.ClaimJobs(ctx, claim)))...)
	}
	requireTaken(t, order, "d", "c", "a", "b")

	// No Flow is passed over for one that fell due a window later.
	for window, first := range map[int64]string{5000: "old", 5001: "warm"} {
		flowType, keys = createInPartitions(t, ctx, client, 5*time.Second, "old", "warm")
		records := must[[]FlowRecord](t)(client.ClaimDue(ctx, ClaimDueOptions{
			Type: flowType, State: "queued", Worker: "w", PartitionKeys: keys, PreferPartitions: keys[1:], PreferWindowMS: window,
		}))
		requireLen(t, records, 1)
		if records[0].PartitionKey != flowType+"-"+first {
			t.Fatalf("window %d took %s first", window, records[0].PartitionKey)
		}
	}

	// What a claim does not take from, it cannot prefer.
	_, claimErr := client.ClaimJobs(ctx, ClaimDueOptions{Type: "t", Worker: "w", PartitionKeys: []string{"a"}, PreferPartitions: []string{"b"}})
	_, reclaimErr := client.Reclaim(ctx, ReclaimOptions{Type: "t", Worker: "w", PartitionKeys: []string{"a"}, PreferPartitions: []string{"b"}})
	for _, err := range []error{claimErr, reclaimErr} {
		if err == nil || !strings.Contains(err.Error(), "prefer_partitions") {
			t.Fatalf("a preference outside the claim returned %v", err)
		}
	}
}

func TestIntegrationCompleteAndClaimPrefersPartitions(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	client := integrationDirectClient(JSONCodec{})
	defer client.Close()
	requireClaimPreference(t, ctx, client)

	flowType, keys := createInPartitions(t, ctx, client, 100*time.Millisecond, "a", "b", "c")
	held := must[[]ClaimedItem](t)(client.ClaimJobs(ctx, ClaimDueOptions{Type: flowType, State: "queued", Worker: "w", PartitionKey: keys[0]}))
	for _, next := range []string{"c", "b"} {
		result, err := client.CompleteAndClaim(ctx, CompleteAndClaimOptions{
			Complete:   CompleteManyOptions{Items: held},
			Claim:      ClaimDueOptions{Type: flowType, State: "queued", Worker: "w", PartitionKey: "ANY", PreferPartitions: keys[2:]},
			NoFallback: !integrationUsesHTTP(),
		})
		if err != nil || result.Completed != 1 {
			t.Fatalf("result %+v, err %v", result, err)
		}
		held = result.Claimed
		requireTaken(t, takenFrom(flowType, held), next)
	}
}

func TestIntegrationPushPrefersPartitions(t *testing.T) {
	if integrationUsesHTTP() {
		t.Skip("push delivery needs the native protocol")
	}
	ctx, cancel := integrationContext(t)
	defer cancel()
	client := integrationDirectClient(JSONCodec{})
	defer client.Close()
	requireClaimPreference(t, ctx, client)

	flowType, keys := createInPartitions(t, ctx, client, 100*time.Millisecond, "a", "b", "c")
	subscription, err := client.OpenPushSubscription(ctx, PushSubscriptionOptions{
		Claim: ClaimDueOptions{
			Type: flowType, State: "queued", Worker: "w", PartitionKey: "ANY", PreferPartitions: []string{keys[2], keys[1]},
		},
		InitialCredits: 1, MaxBatch: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	requireTaken(t, takenFrom(flowType, must[[]ClaimedItem](t)(subscription.Next(ctx))), "c")
	if err := subscription.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestIntegrationWorkerPrefersWhatItHoldsNow(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	client := integrationDirectClient(JSONCodec{})
	defer client.Close()
	requireClaimPreference(t, ctx, client)

	flowType, keys := createInPartitions(t, ctx, client, 100*time.Millisecond, "a", "b", "c", "d")
	loaded := keys[3:]
	var seen []string
	worker := NewQueueClient(client).Queue(flowType).Worker("w", func(_ context.Context, job FlowRecord) error {
		seen = append(seen, strings.TrimPrefix(job.PartitionKey, flowType+"-"))
		loaded = keys[1:2]
		return nil
	}, WorkerOptions{BatchSize: 1, PartitionKeys: keys, PreferPartitionsFunc: func() []string { return loaded }})
	for range keys {
		if _, err := worker.RunOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	requireTaken(t, seen, "d", "b", "a", "c")
}
