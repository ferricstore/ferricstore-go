package ferricstore_test

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

// Two hundred mails go into the queue in one request instead of two hundred.
func ExampleQueue_EnqueueMany() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()
	newsletter := ferricstore.NewQueueClient(client).Queue("newsletter")

	mails := make([]ferricstore.CreateItem, 200)
	for i := range mails {
		mails[i] = ferricstore.CreateItem{
			ID:      fmt.Sprintf("newsletter-12:reader-%d", i),
			Payload: fmt.Sprintf("reader-%d@example.com", i),
		}
	}
	_, err := newsletter.EnqueueMany(ctx, mails, ferricstore.CreateManyOptions{PartitionKey: "newsletter-12"})
	if err != nil {
		log.Fatal(err)
	}

	worker := newsletter.Worker("mailer-1", func(ctx context.Context, job ferricstore.FlowRecord) error {
		return nil // send it
	}, ferricstore.WorkerOptions{PartitionKey: "newsletter-12", BatchSize: 100, Concurrency: 16})
	first, err := worker.RunOnce(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("sent", first.Completed)

	// Prints:
	// sent 100
}

// The policy says how a queue tries again: five times, first after a second,
// then after two, four and so on, at most a minute. Set it when you deploy.
func ExampleQueue_InstallPolicy() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	policy, err := ferricstore.NewQueueClient(client).Queue("policy-mail").InstallPolicy(ctx, ferricstore.PolicyOptions{
		Retry: &ferricstore.RetryPolicy{
			MaxRetries: 5,
			Backoff:    "exponential",
			BaseMS:     1_000,
			MaxMS:      60_000,
			JitterPct:  20, // so that a hundred failed mails do not come back at once
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("retries:", policy.Retry["max_retries"])

	// Prints:
	// retries: 5
}

// The card is charged once, even if the worker dies between the charge and the
// next step: the result is stored together with the move to "charged", and the
// worker that takes over gets the stored result instead of charging again.
func ExampleWorkflowContext_Step() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer func() { _ = client.Close() }()

	orders := ferricstore.NewWorkflowClient(client).Workflow("step-order", "charge")
	charge := func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		step, err := w.Step(ctx, "charge-card:v1", func() (any, error) {
			fmt.Println("charging the card")
			// Give the provider this key too: a worker can still die after
			// the charge and before its result is stored.
			key := w.ID() + ":charge-card:v1"
			return "receipt for " + key, nil
		}, "charged")
		if err != nil {
			return nil, err
		}
		return step.OutcomeOr(ferricstore.TransitionTo("ship", step.Result())), nil
	}
	orders.State("charge", charge)
	orders.State("charged", charge) // a worker that takes over starts here
	orders.State("ship", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		fmt.Println("shipping with", w.Payload())
		return ferricstore.CompleteWith(nil), nil
	})

	if _, err := orders.Start(ctx, "step-order-1", nil, ferricstore.CreateOptions{}); err != nil {
		log.Fatal(err)
	}
	worker := orders.Worker("orders-1", nil, ferricstore.WorkerOptions{})
	for {
		result, err := worker.RunOnce(ctx)
		if err != nil {
			log.Fatal(err)
		}
		if result.Claimed == 0 {
			break
		}
	}

	// Prints:
	// charging the card
	// shipping with receipt for step-order-1:charge-card:v1
}

// A report is made of two parts that different workers write at the same time.
// The report waits for both, without a worker, and then joins them.
func ExampleWaitForChildren() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer func() { _ = client.Close() }()
	workflows := ferricstore.NewWorkflowClient(client)

	parts := workflows.Workflow("report-chapter", "queued") // where children start
	parts.State("queued", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		return ferricstore.CompleteWith(fmt.Sprintf("the %s chapter", w.Payload())), nil
	})

	reports := workflows.Workflow("report-book", "split")
	reports.State("split", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		return ferricstore.WaitForChildren([]ferricstore.ChildSpec{
			{ID: w.ID() + ":1-sales", Type: "report-chapter", Payload: "sales"},
			{ID: w.ID() + ":2-costs", Type: "report-chapter", Payload: "costs"},
		}, ferricstore.WaitForChildrenOptions{
			GroupID:   "chapters",
			WaitState: "waiting_for_chapters",
			Success:   "bind",
			Failure:   "chapter_failed",
		}), nil
	})
	reports.State("bind", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		chapters, err := w.ChildResults(ctx, "chapters")
		if err != nil {
			return nil, err
		}
		for _, chapter := range chapters.Children {
			fmt.Println("binding", chapter.Result)
		}
		return ferricstore.CompleteWith(len(chapters.Children)), nil
	})
	reports.State("chapter_failed", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		return ferricstore.FailWith("a chapter could not be written"), nil
	})

	if _, err := reports.Start(ctx, "report-december", nil, ferricstore.CreateOptions{}); err != nil {
		log.Fatal(err)
	}
	reporter := reports.Worker("reporter-1", nil, ferricstore.WorkerOptions{})
	writer := parts.Worker("writer-1", nil, ferricstore.WorkerOptions{})
	for _, turn := range []*ferricstore.WorkflowWorker{reporter, writer, writer, reporter} {
		if _, err := turn.RunOnce(ctx); err != nil {
			log.Fatal(err)
		}
	}

	// Prints:
	// binding the sales chapter
	// binding the costs chapter
}

// The nightly report starts at 9 in New York, summer and winter. Nothing in
// your program has to run at that moment: the server creates the Flow, and a
// worker takes it.
func ExampleClient_ScheduleCreate() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	schedule, err := client.ScheduleCreate(ctx, "daily-sales-report", ferricstore.ScheduleOptions{
		Cron:     "0 9 * * *",
		Timezone: "America/New_York",
		Target: map[string]any{
			"type":      "sales-report",
			"state":     "queued",
			"id_prefix": "sales-report-", // each day's Flow gets an id of its own
		},
		Overwrite: ferricstore.Bool(true), // a deploy may set it again
	})
	if err != nil {
		log.Fatal(err)
	}
	next := time.UnixMilli(*schedule.NextRunAtMS)
	fmt.Println(schedule.State, next.After(time.Now()))

	// Run it once now, to see that the target is right.
	fired, err := client.ScheduleFire(ctx, "daily-sales-report", ferricstore.ScheduleFireOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(strings.HasPrefix(fired.TargetID, "sales-report-"))

	// Prints:
	// active true
	// true
}
