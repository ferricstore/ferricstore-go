package ferricstore_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

// A customer may use 100,000 tokens a day. An agent reserves what a call could
// cost before it makes it, and settles what it did cost afterwards.
func ExampleClient_BudgetReserve() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	const scope, call = "tokens:tenant-a", "agent-7:call-1"
	day := ferricstore.Int64(24 * 60 * 60 * 1000)
	reserved, err := client.BudgetReserve(ctx, scope, 4_000, ferricstore.Int64(100_000), day, call, nil)
	if err != nil {
		log.Fatal("over the budget, or the server cannot be reached: ", err)
	}
	fmt.Println("left while the call runs:", reserved.Remaining)

	settled, err := client.BudgetCommit(ctx, scope, call, 1_250, map[string]any{"model": "large"}, nil)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("left after it:", settled.Remaining)

	// Prints:
	// left while the call runs: 96000
	// left after it: 98750
}

// The payment provider allows two calls at a time. Every process leases its
// share of them, so together they stay below the limit.
func ExampleClient_LimitLease() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	const scope, process = "calls:payments", int64(1)
	_, err := client.LimitLease(ctx, scope, process, 2, 60_000, ferricstore.Int64(2), nil)
	if err != nil {
		log.Fatal(err)
	}
	spent, err := client.LimitSpend(ctx, scope, process, 1, nil)
	if err != nil {
		log.Fatal("no call is free: ", err)
	}
	fmt.Println("calling the provider")

	_, err = client.LimitRelease(ctx, scope, ferricstore.LimitReleaseOptions{
		ShardID: process, ReservationIDs: spent.ReservationIDs,
	})
	if err != nil {
		log.Fatal(err)
	}

	// Prints:
	// calling the provider
}

// A refund of more than 1,000 needs a person. The request is stored beside the
// Flow; the decision comes from a web page, hours later perhaps.
func ExampleClient_ApprovalRequest() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()
	if _, err := client.Create(ctx, ferricstore.CreateOptions{ID: "refund-88", Type: "refund", State: "awaiting_approval"}); err != nil {
		log.Fatal(err)
	}

	_, err := client.ApprovalRequest(ctx, "refund-88:approval", ferricstore.ApprovalRequestOptions{
		FlowID:      "refund-88",
		Scope:       "refunds",
		Reason:      "1,400 is over the limit of 1,000",
		RequestedBy: "refund-worker",
		Assignees:   []string{"finance"},
	})
	if err != nil {
		log.Fatal(err)
	}

	// In the web page's handler. The approval alone moves nothing: signal the
	// Flow, or let the worker ask with ApprovalGet.
	decision, err := client.ApprovalApprove(ctx, "refund-88:approval", "finance", "checked the invoice", nil)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(decision.Status, "by", decision.Approver)

	// Prints:
	// approved by finance
}

// The bank takes no idempotency key. The worker writes down that it is about
// to pay, so the next worker learns that somebody got this far.
func ExampleClient_EffectReserve() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()
	if _, err := client.Create(ctx, ferricstore.CreateOptions{ID: "payout-5", Type: "payout"}); err != nil {
		log.Fatal(err)
	}
	jobs, err := client.ClaimJobs(ctx, ferricstore.ClaimDueOptions{Type: "payout", Worker: "payer-1"})
	if err != nil || len(jobs) == 0 {
		log.Fatal("no job: ", err)
	}

	job := jobs[0]
	effect, err := client.EffectReserve(ctx, job.ID, "wire-transfer", "bank.transfer", ferricstore.EffectReserveOptions{
		PartitionKey:    job.PartitionKey,
		LeaseToken:      job.LeaseToken,
		FencingToken:    &job.FencingToken,
		OperationDigest: "pay 250.00 to account 12-34", // the same key with other work is refused
		IdempotencyKey:  job.ID + ":wire-transfer",
	})
	if err != nil {
		log.Fatal(err)
	}
	if effect.Decision == "already_reserved" {
		log.Fatal("an earlier try got this far: ask the bank before paying again")
	}
	fmt.Println("nobody paid yet: paying")
	_, err = client.EffectConfirm(ctx, job.ID, "wire-transfer", ferricstore.EffectStatusOptions{
		PartitionKey: job.PartitionKey, LeaseToken: job.LeaseToken, FencingToken: &job.FencingToken,
		ExternalID: "transfer-9912",
	})
	if err != nil {
		log.Fatal(err)
	}

	// Prints:
	// nobody paid yet: paying
}

// The payment provider is down. One worker opens the circuit, and all the
// others stop calling until it closes again.
func ExampleClient_CircuitOpen() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	if _, err := client.CircuitOpen(ctx, "payments", ferricstore.Int64(30_000), nil, nil); err != nil {
		log.Fatal(err)
	}
	circuit, err := client.CircuitGet(ctx, "payments")
	if err != nil {
		log.Fatal(err)
	}
	if circuit != nil && circuit.Status == "open" {
		fmt.Println("payments are down, trying later")
	}

	// Prints:
	// payments are down, trying later
}

// A page of failed orders, newest first.
func ExampleClient_FlowQuery() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()
	if _, err := client.Create(ctx, ferricstore.CreateOptions{
		ID: "query-order-1", Type: "query-order", State: "charge", PartitionKey: "tenant-q",
	}); err != nil {
		log.Fatal(err)
	}

	const query = `FROM runs
		WHERE partition_key = @tenant AND type = @type AND state = @state
		ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS`
	parameters := map[string]any{"tenant": "tenant-q", "type": "query-order", "state": "charge"}

	// An index follows a change after a moment. A list on a page shows the
	// next one; this example has to wait for it.
	var page *ferricstore.FlowQueryResult
	for attempt := 0; attempt < 50; attempt++ {
		var err error
		page, err = client.FlowQuery(ctx, query, parameters)
		var refused *ferricstore.FlowQueryError
		if errors.As(err, &refused) {
			log.Fatal("the query is not right: ", refused)
		}
		if err != nil {
			log.Fatal(err)
		}
		if len(page.Records) > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, order := range page.Records {
		fmt.Printf("%s %s\n", order["id"], order["state"])
	}

	// Prints:
	// query-order-1 charge
}

// Only the columns that a list shows come back, which saves network and time.
func ExampleProjectFlowQuery() {
	customer, err := ferricstore.FlowAttributeProjection("customer")
	if err != nil {
		log.Fatal(err)
	}
	query, err := ferricstore.ProjectFlowQuery(
		"FROM runs WHERE run_id = @id",
		ferricstore.FlowProjectionRecord,
		ferricstore.FlowRunID, ferricstore.FlowRunState, customer,
	)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(query)

	// Output:
	// FROM runs WHERE run_id = @id RETURN RECORD (run_id, state, attribute['customer'])
}

// The server sends jobs the moment they come due, as many as the worker said
// it has room for. Needs ferricstore2 0.2.2 or newer.
func ExampleClient_OpenPushSubscription() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	jobs, err := client.OpenPushSubscription(ctx, ferricstore.PushSubscriptionOptions{
		Claim:          ferricstore.ClaimDueOptions{Type: "push-mail", Worker: "mailer-1", LeaseMS: 30_000},
		InitialCredits: 100, // the server may send 100 jobs before we answer
		MaxBatch:       50,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = jobs.Close(context.Background()) }()
	if _, err := client.Create(ctx, ferricstore.CreateOptions{ID: "push-mail-1", Type: "push-mail"}); err != nil {
		log.Fatal(err)
	}

	batch, err := jobs.Next(ctx) // a worker does this in a loop
	if err != nil {
		log.Fatal(err)
	}
	for _, job := range batch {
		fmt.Println("sending", job.ID)
	}
	if _, err := client.CompleteMany(ctx, ferricstore.CompleteManyOptions{Items: batch}); err != nil {
		log.Fatal(err)
	}
	if err := jobs.GrantCredits(ctx, len(batch)); err != nil { // room again
		log.Fatal(err)
	}

	// Prints on ferricstore2:
	// sending push-mail-1
}
