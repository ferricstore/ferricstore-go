//go:build integration

package ferricstore

import (
	"testing"
	"time"
)

func TestIntegrationFlowRoundTrip(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()

	client := integrationClient(JSONCodec{})
	defer client.Close()

	requireString(t, must[string](t)(client.Ping(ctx)), "PONG")
	rawPing, err := client.CommandExecWithContext(
		ctx, "PING", &RequestContext{Subject: "go-sdk-smoke", Tenant: "tenant-a"},
	)
	if err != nil || asString(rawPing) != "PONG" {
		t.Fatalf("COMMAND_EXEC PING with request context = %#v, %v", rawPing, err)
	}

	runID := integrationSuffix("smoke")
	id := "go-sdk:flow:" + runID
	typeName := "go-sdk-integration"
	partition := id + ":partition"

	now := time.Now().UnixMilli()
	_ = must[*FlowRecord](t)(client.Create(ctx, CreateOptions{
		ID:           id,
		Type:         typeName,
		State:        "queued",
		PartitionKey: partition,
		Payload:      map[string]any{"step": 1},
		MaxActiveMS:  int64(60_000),
		RunAtMS:      now,
		NowMS:        now,
		Idempotent:   Bool(true),
	}))

	job := claimOne(t, ctx, client, typeName, "queued", partition, "go-sdk-worker", now+1, 30_000)
	_ = must[*FlowRecord](t)(client.Complete(ctx, CompleteOptions{
		ID:           job.ID,
		LeaseToken:   job.LeaseToken,
		FencingToken: job.FencingToken,
		PartitionKey: job.PartitionKey,
		Result:       map[string]any{"ok": true},
	}))

	record := must[*FlowRecord](t)(client.Get(ctx, id, partition, nil))
	if record == nil || record.State != "completed" || record.MaxActiveMS != 60_000 {
		t.Fatalf("expected completed flow, got %#v", record)
	}
}

func TestIntegrationFlowQueryPlannerReady(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()

	client := integrationClient(JSONCodec{})
	defer client.Close()

	suffix := integrationSuffix("query-ready")
	result, err := client.FlowQuery(ctx,
		"FROM runs WHERE partition_key = @partition AND type = @type AND state = @state RETURN COUNT",
		map[string]any{
			"partition": "go-sdk:query-ready:" + suffix,
			"type":      "go-sdk-query-ready-" + suffix,
			"state":     "queued",
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if result == nil || result.Count == nil || *result.Count != 0 {
		t.Fatalf("query planner readiness result = %#v", result)
	}
}
