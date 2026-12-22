//go:build integration

package ferricstore

import (
	"context"
	"strings"
	"testing"
	"time"
)

// requireFlowRelease skips the test on servers older than ferricstore2 0.2.11.
func requireFlowRelease(t *testing.T, ctx context.Context, client *Client) {
	t.Helper()
	err := client.Release(ctx, ReleaseOptions{ID: "missing", LeaseToken: "none", PartitionKey: "none"})
	if err == nil {
		t.Fatal("a release of a missing Flow was accepted")
	}
	if strings.Contains(err.Error(), "flow not found") {
		return
	}
	if text := strings.ToLower(err.Error()); strings.Contains(text, "unknown command") || strings.Contains(text, "unsupported") || strings.Contains(text, "opcode") {
		t.Skipf("the server has no FLOW.RELEASE: %v", err)
	}
	t.Fatal(err)
}

func TestIntegrationFlowRelease(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	client := integrationClient(JSONCodec{})
	defer client.Close()
	requireFlowRelease(t, ctx, client)

	flowType := "go-release-" + integrationSuffix("one")
	policy := must[PolicySnapshot](t)(client.SetPolicy(ctx, flowType, PolicyOptions{MaxReleases: Int64(5)}))
	if policy.MaxReleases == nil || *policy.MaxReleases != 5 {
		t.Fatalf("policy %+v", policy)
	}
	queue := NewQueueClient(client).Queue(flowType)
	ids := []string{flowType + "-a", flowType + "-b"}
	for _, id := range ids {
		if _, err := queue.Enqueue(ctx, id, nil, CreateOptions{PartitionKey: "p"}); err != nil {
			t.Fatal(err)
		}
	}
	claim := func() []ClaimedItem {
		return must[[]ClaimedItem](t)(client.ClaimJobs(ctx, ClaimDueOptions{
			Type: flowType, State: "queued", Worker: "w", PartitionKey: "p", Limit: 2,
		}))
	}
	jobs := claim()
	requireLen(t, jobs, 2)
	first := ReleaseOptions{ID: jobs[0].ID, LeaseToken: jobs[0].LeaseToken, FencingToken: jobs[0].FencingToken, PartitionKey: "p", Reason: "deploy"}
	if err := client.Release(ctx, first); err != nil {
		t.Fatal(err)
	}
	record := must[*FlowRecord](t)(client.Get(ctx, jobs[0].ID, "p", nil))
	if record.State != "queued" || record.Releases != 1 {
		t.Fatalf("released Flow %+v", record)
	}

	stale := jobs[1]
	stale.FencingToken += 7
	released, err := client.ReleaseMany(ctx, ReleaseManyOptions{Items: []ClaimedItem{stale}, Independent: Bool(true)})
	if released != 0 || err == nil || !leaseGone(err.Error()) {
		t.Fatalf("a stale lease released %d, err %v", released, err)
	}
	released, err = client.ReleaseMany(ctx, ReleaseManyOptions{Items: jobs[1:], Reason: "deploy", Independent: Bool(true)})
	if released != 1 || err != nil {
		t.Fatalf("released %d, err %v", released, err)
	}
	requireLen(t, claim(), 2)
}

func TestIntegrationWorkerDrain(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	client := integrationClient(JSONCodec{})
	defer client.Close()
	requireFlowRelease(t, ctx, client)

	flowType := "go-drain-" + integrationSuffix("one")
	queue := NewQueueClient(client).Queue(flowType)
	for _, suffix := range []string{"-a", "-b", "-c", "-d"} {
		if _, err := queue.Enqueue(ctx, flowType+suffix, nil, CreateOptions{PartitionKey: "p"}); err != nil {
			t.Fatal(err)
		}
	}
	running := make(chan struct{})
	seen := 0
	handle := queue.Worker("w", func(ctx context.Context, _ FlowRecord) error {
		if seen++; seen == 2 {
			close(running)
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}, WorkerOptions{PartitionKey: "p", BatchSize: 4}).Start(ctx, 10*time.Millisecond)
	<-running
	result, err := handle.Drain(DrainOptions{Timeout: 50 * time.Millisecond, Reason: "deploy"})
	if err != nil || result.Completed != 1 || result.Released != 3 {
		t.Fatalf("drained %+v, err %v", result, err)
	}
	jobs := must[[]ClaimedItem](t)(client.ClaimJobs(ctx, ClaimDueOptions{
		Type: flowType, State: "queued", Worker: "next", PartitionKey: "p", Limit: 4,
	}))
	requireLen(t, jobs, 3)
}
