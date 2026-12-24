package ferricstore_test

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

// A Flow is one piece of work. Its id says what the work is, its type which
// workers do it, its state what has to happen next.
func ExampleClient_Create() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer func() { _ = client.Close() }()

	order := ferricstore.CreateOptions{
		ID:           "create-order-1042",
		Type:         "create-order",
		State:        "charge",
		PartitionKey: "tenant-a",
		Payload:      map[string]any{"total": 129},
		Attributes:   map[string]any{"region": "eu"}, // for queries
	}
	if _, err := client.Create(ctx, order); err != nil {
		log.Fatal(err)
	}

	// The same order again, because the visitor pressed the button twice.
	_, err := client.Create(ctx, order)
	fmt.Println(err != nil)
	order.Idempotent = ferricstore.Bool(true) // the same Flow again is fine
	_, err = client.Create(ctx, order)
	fmt.Println(err != nil)

	// Prints:
	// true
	// false
}

// Claim, work, complete: what a queue worker does for you. Use it when your
// program has a loop of its own.
func ExampleClient_ClaimDue() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer func() { _ = client.Close() }()
	_, err := client.Create(ctx, ferricstore.CreateOptions{
		ID: "resize-cat", Type: "resize-picture", Payload: "cat.png",
	})
	if err != nil {
		log.Fatal(err)
	}

	pictures, err := client.ClaimDue(ctx, ferricstore.ClaimDueOptions{
		Type:    "resize-picture",
		Worker:  "resizer-1",
		LeaseMS: 60_000, // the picture is ours for a minute
		Limit:   10,
		Payload: ferricstore.Bool(true),
	})
	if err != nil {
		log.Fatal(err)
	}
	for _, picture := range pictures {
		fmt.Println("resizing", picture.Payload)
		// The tokens prove that the claim is still ours.
		_, err := client.Complete(ctx, ferricstore.CompleteOptions{
			ID:           picture.ID,
			LeaseToken:   picture.LeaseToken,
			FencingToken: picture.FencingToken,
			PartitionKey: picture.PartitionKey,
			Result:       map[string]any{"width": 640},
		})
		if err != nil {
			log.Fatal(err)
		}
	}

	// Prints:
	// resizing cat.png
}

// The mail server is busy. The job goes back with the reason and comes due
// again in a minute; after the retries the policy allows it ends as failed.
func ExampleClient_Retry() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer func() { _ = client.Close() }()
	if _, err := client.Create(ctx, ferricstore.CreateOptions{ID: "retry-mail-1", Type: "retry-mail"}); err != nil {
		log.Fatal(err)
	}
	jobs, err := client.ClaimJobs(ctx, ferricstore.ClaimDueOptions{Type: "retry-mail", Worker: "mailer-1"})
	if err != nil || len(jobs) == 0 {
		log.Fatal("no job: ", err)
	}

	job := jobs[0]
	_, err = client.Retry(ctx, ferricstore.RetryOptions{
		ID:           job.ID,
		LeaseToken:   job.LeaseToken,
		FencingToken: job.FencingToken,
		PartitionKey: job.PartitionKey,
		Error:        "mail server answered 421, too many connections",
		RunAtMS:      time.Now().Add(time.Minute).UnixMilli(), // left out, the policy's wait is taken
	})
	if err != nil {
		log.Fatal(err)
	}
	mail, err := client.Get(ctx, job.ID, "", nil)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(mail.State, "after", mail.Raw["attempts"], "attempt")

	// Prints:
	// queued after 1 attempt
}

// A GPU worker claimed a job for a model it cannot load. Nothing went wrong,
// so it hands the job back: another worker can take it at once, and no retry
// is used up. Needs ferricstore2 0.2.11 or newer.
func ExampleClient_Release() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()
	if _, err := client.Create(ctx, ferricstore.CreateOptions{ID: "render-1", Type: "render"}); err != nil {
		log.Fatal(err)
	}
	jobs, err := client.ClaimJobs(ctx, ferricstore.ClaimDueOptions{Type: "render", Worker: "gpu-1"})
	if err != nil || len(jobs) == 0 {
		log.Fatal("no job: ", err)
	}

	err = client.Release(ctx, ferricstore.ReleaseOptions{
		ID:           jobs[0].ID,
		LeaseToken:   jobs[0].LeaseToken,
		FencingToken: jobs[0].FencingToken,
		PartitionKey: jobs[0].PartitionKey,
		Reason:       "model does not fit",
	})
	if err != nil {
		log.Fatal(err)
	}
	jobs, err = client.ClaimJobs(ctx, ferricstore.ClaimDueOptions{Type: "render", Worker: "gpu-2"})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("gpu-2 has", jobs[0].ID)

	// Prints on ferricstore2:
	// gpu-2 has render-1
}

// The order waits for its payment in a state that no worker claims. The
// payment provider's webhook signals it, and it goes on to be packed.
func ExampleClient_Signal() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer func() { _ = client.Close() }()
	_, err := client.Create(ctx, ferricstore.CreateOptions{
		ID: "signal-order-1042", Type: "signal-order", State: "awaiting_payment",
	})
	if err != nil {
		log.Fatal(err)
	}

	// In the webhook's handler. The provider may deliver an event twice; its
	// id as idempotency key makes the second one harmless.
	_, err = client.Signal(ctx, ferricstore.SignalOptions{
		ID:             "signal-order-1042",
		Signal:         "paid",
		IdempotencyKey: "evt_8821",
		IfStates:       []string{"awaiting_payment"},
		TransitionTo:   "pack",
		NamedValues:    ferricstore.NamedValues{Values: map[string]any{"receipt": "ch_77"}},
	})
	if err != nil {
		log.Fatal(err)
	}
	order, err := client.Get(ctx, "signal-order-1042", "", []string{"receipt"})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(order.State, order.Values["receipt"])

	// Prints:
	// pack ch_77
}

// A Flow says what happened to it, step by step.
func ExampleClient_History() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()
	if _, err := client.Create(ctx, ferricstore.CreateOptions{ID: "history-1", Type: "history-demo"}); err != nil {
		log.Fatal(err)
	}
	jobs, err := client.ClaimJobs(ctx, ferricstore.ClaimDueOptions{Type: "history-demo", Worker: "worker-1"})
	if err != nil {
		log.Fatal(err)
	}
	if _, err := client.CompleteMany(ctx, ferricstore.CompleteManyOptions{Items: jobs}); err != nil {
		log.Fatal(err)
	}

	events, err := client.History(ctx, ferricstore.HistoryOptions{ID: "history-1"})
	if err != nil {
		log.Fatal(err)
	}
	for _, entry := range events {
		event := entry.([]any) // the event's id, then its fields
		fields := event[1].(map[string]any)
		fmt.Printf("%s\n", fields["event"])
	}

	// Prints:
	// created
	// claimed
	// completed
}

// A scan of 40 MB is stored once and handed from step to step by reference.
// Only the step that needs it reads it.
func ExampleClient_ValuePut() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	scan := []byte("%PDF-1.7 ...")
	answer, err := client.ValuePut(ctx, scan, ferricstore.ValuePutOptions{
		PartitionKey: "claims",                               // that of the Flows that use it
		TTLMS:        ferricstore.Int64(24 * 60 * 60 * 1000), // a day, unless a Flow uses it
	})
	if err != nil {
		log.Fatal(err)
	}
	reference := fmt.Sprintf("%s", answer.(map[string]any)["ref"])

	_, err = client.Create(ctx, ferricstore.CreateOptions{
		ID: "claim-form-7", Type: "claim-form", State: "read", PartitionKey: "claims",
		ValueRefs: map[string]string{"scan": reference},
	})
	if err != nil {
		log.Fatal(err)
	}
	values, err := client.ValueMGet(ctx, []string{reference}, nil)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%d bytes\n", len(values[0].([]byte)))

	// Prints:
	// 12 bytes
}

// The receipt belongs to an order that exists: it gets a name there, and is
// kept for as long as the order.
func ExampleClient_PutValue() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer func() { _ = client.Close() }()
	if _, err := client.Create(ctx, ferricstore.CreateOptions{ID: "value-order-1", Type: "value-order"}); err != nil {
		log.Fatal(err)
	}

	_, err := client.PutValue(ctx, "receipt", map[string]any{"charge": "ch_77", "amount": 129},
		ferricstore.ValuePutOptions{OwnerFlowID: "value-order-1"})
	if err != nil {
		log.Fatal(err)
	}
	order, err := client.Get(ctx, "value-order-1", "", []string{"receipt"})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(order.Values["receipt"])

	// Prints:
	// map[amount:129 charge:ch_77]
}

// The bug in the packing step is fixed. The failed order goes back to that
// step and runs again from there, with its history kept.
func ExampleClient_Rewind() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()
	if _, err := client.Create(ctx, ferricstore.CreateOptions{ID: "rewind-1", Type: "rewind-order", State: "pack"}); err != nil {
		log.Fatal(err)
	}
	jobs, err := client.ClaimJobs(ctx, ferricstore.ClaimDueOptions{Type: "rewind-order", State: "pack", Worker: "packer-1"})
	if err != nil {
		log.Fatal(err)
	}
	if _, err := client.FailMany(ctx, ferricstore.FailManyOptions{Items: jobs, Error: "nil pointer"}); err != nil {
		log.Fatal(err)
	}

	events, err := client.History(ctx, ferricstore.HistoryOptions{ID: "rewind-1"})
	if err != nil {
		log.Fatal(err)
	}
	created := fmt.Sprintf("%s", events[0].([]any)[0])
	_, err = client.Rewind(ctx, ferricstore.RewindOptions{
		ID: "rewind-1", ToEvent: created, ExpectState: "failed",
	})
	if err != nil {
		log.Fatal(err)
	}
	order, err := client.Get(ctx, "rewind-1", "", nil)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(order.State)

	// Prints:
	// pack
}

// The lease ran out while the worker was slow, and another worker took the
// Flow. What the first one still sends is refused.
func ExampleClient_Complete_staleLease() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()
	if _, err := client.Create(ctx, ferricstore.CreateOptions{ID: "stale-1", Type: "stale-demo"}); err != nil {
		log.Fatal(err)
	}
	claim := ferricstore.ClaimDueOptions{Type: "stale-demo", Worker: "slow-worker", LeaseMS: 50}
	slow, err := client.ClaimJobs(ctx, claim)
	if err != nil {
		log.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	claim.Worker, claim.LeaseMS = "quick-worker", 30_000
	if _, err := client.ClaimJobs(ctx, claim); err != nil {
		log.Fatal(err)
	}

	_, err = client.Complete(ctx, ferricstore.CompleteOptions{
		ID: slow[0].ID, LeaseToken: slow[0].LeaseToken, FencingToken: slow[0].FencingToken,
		PartitionKey: slow[0].PartitionKey,
	})
	if err != nil && strings.Contains(err.Error(), "stale flow lease") {
		fmt.Println("dropped the work: another worker has it")
	}

	// Prints:
	// dropped the work: another worker has it
}
