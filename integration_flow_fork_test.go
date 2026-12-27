//go:build integration

package ferricstore

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestIntegrationFlowForkAndMaxRunningPolicy(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()

	client := integrationClient(JSONCodec{})
	defer client.Close()

	runID := integrationSuffix("fork-max-running")
	flowType := "go-sdk-fork-" + runID
	partition := "go-sdk:fork:" + runID + ":partition"

	policy := must[PolicySnapshot](t)(client.SetPolicy(ctx, flowType, PolicyOptions{
		Replace:        Bool(true),
		RetentionTTLMS: 600_000,
		StatePolicies: map[string]FlowStatePolicy{
			"queued": {MaxRunning: 1},
		},
	}))
	if policy.Generation <= 0 {
		t.Fatalf("policy generation = %d", policy.Generation)
	}

	sourceID := "go-sdk:fork-src:" + runID
	created := must[*FlowRecord](t)(client.Create(ctx, CreateOptions{
		ID:           sourceID,
		Type:         flowType,
		State:        "queued",
		PartitionKey: partition,
		Payload:      map[string]any{"prompt": "hello"},
		Idempotent:   Bool(true),
		ReturnRecord: true,
	}))
	if created == nil || created.Version <= 0 {
		t.Fatalf("source create = %#v", created)
	}

	secondID := "go-sdk:fork-second:" + runID
	_ = must[*FlowRecord](t)(client.Create(ctx, CreateOptions{
		ID:           secondID,
		Type:         flowType,
		State:        "queued",
		PartitionKey: partition,
		Payload:      map[string]any{"prompt": "second"},
		Idempotent:   Bool(true),
	}))

	// MaxRunning=1 allows claiming one Flow and refuses a second concurrent claim.
	firstClaim := must[[]ClaimedItem](t)(client.ClaimJobs(ctx, ClaimDueOptions{
		Type:         flowType,
		State:        "queued",
		Worker:       "go-sdk-max-running-worker",
		PartitionKey: partition,
		LeaseMS:      30_000,
		Limit:        1,
	}))
	requireLen(t, firstClaim, 1)

	_, limitErr := client.ClaimJobs(ctx, ClaimDueOptions{
		Type:         flowType,
		State:        "queued",
		Worker:       "go-sdk-max-running-worker",
		PartitionKey: partition,
		LeaseMS:      30_000,
		Limit:        1,
	})
	var govErr *GovernanceError
	if !errors.As(limitErr, &govErr) || govErr.Reason != GovernanceLimitExhausted {
		t.Fatalf("second claim under MaxRunning=1 err = %T %v, want GovernanceLimitExhausted", limitErr, limitErr)
	}

	_ = must[*FlowRecord](t)(client.Complete(ctx, CompleteOptions{
		ID:           firstClaim[0].ID,
		LeaseToken:   firstClaim[0].LeaseToken,
		FencingToken: firstClaim[0].FencingToken,
		PartitionKey: firstClaim[0].PartitionKey,
	}))

	events := must[[]any](t)(client.History(ctx, HistoryOptions{
		ID:           sourceID,
		PartitionKey: partition,
		Count:        5,
	}))
	requireLenAtLeast(t, events, 1)
	firstEvent, ok := events[0].([]any)
	if !ok || len(firstEvent) < 1 {
		t.Fatalf("unexpected history event: %#v", events[0])
	}
	toEvent := fmt.Sprintf("%s", firstEvent[0])

	groupName := "go-sdk-exp-" + strings.ReplaceAll(runID, ":", "-")
	forked := must[ForkResult](t)(client.Fork(ctx, ForkOptions{
		ID:           sourceID,
		PartitionKey: partition,
		ToEvent:      toEvent,
		Group:        groupName,
		Arm:          "arm-a",
		Count:        2,
	}))
	requireLen(t, forked.IDs, 2)
	if forked.Group != groupName || forked.Arm != "arm-a" || forked.SourceID != sourceID {
		t.Fatalf("fork result = %+v", forked)
	}

	group := must[ForkGroup](t)(client.ForkGet(ctx, groupName))
	arm, ok := group.Arms["arm-a"]
	if !ok || len(arm.Runs) != 2 {
		t.Fatalf("fork group = %+v", group)
	}

	forkClaimed := must[[]FlowRecord](t)(client.ClaimDue(ctx, ClaimDueOptions{
		Type:      flowType,
		State:     "queued",
		Worker:    "go-sdk-fork-worker",
		ForkGroup: groupName,
		ForkArm:   "arm-a",
		LeaseMS:   30_000,
		Limit:     1,
	}))
	requireLen(t, forkClaimed, 1)
	_ = must[*FlowRecord](t)(client.Complete(ctx, CompleteOptions{
		ID:           forkClaimed[0].ID,
		LeaseToken:   forkClaimed[0].LeaseToken,
		FencingToken: forkClaimed[0].FencingToken,
		PartitionKey: forkClaimed[0].PartitionKey,
		Result:       map[string]any{"arm": "arm-a"},
	}))

	cancelled := must[ForkCancelResult](t)(client.ForkCancel(ctx, groupName, "experiment complete"))
	if cancelled.Group != groupName || len(cancelled.Cancelled) != 1 || cancelled.AlreadyTerminal != 1 {
		t.Fatalf("fork cancel = %+v", cancelled)
	}
}
