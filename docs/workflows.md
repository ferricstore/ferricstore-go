# Workflows and states

A workflow is for work of several steps that take time or can fail one by one:
charge an order, pack it, ship it. Each step is a **state**. When a step is done
the Flow moves to the next state, and that move is on disk. A crash while
shipping never charges the card again. For work of one step a
[queue](queues.md) is enough.

```go
package main

import (
	"context"
	"fmt"
	"log"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

func main() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer func() { _ = client.Close() }()

	orders := ferricstore.NewWorkflowClient(client).Workflow("workflows-order", "charge")
	orders.State("charge", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		order := w.Payload().(map[string]any)
		fmt.Println("charging", order["total"])
		order["receipt"] = "ch_77"
		return ferricstore.TransitionTo("ship", order), nil // the next step's payload
	})
	orders.State("ship", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		order := w.Payload().(map[string]any)
		fmt.Println("shipping, paid with", order["receipt"])
		return ferricstore.CompleteWith(map[string]any{"parcel": "ZX-81"}), nil
	})

	_, err := orders.Start(ctx, "workflows-order-1042", map[string]any{"total": 129},
		ferricstore.CreateOptions{Idempotent: ferricstore.Bool(true)})
	if err != nil {
		log.Fatal(err)
	}

	worker := orders.Worker("orders-1", nil, ferricstore.WorkerOptions{Concurrency: 8})
	for {
		result, err := worker.RunOnce(ctx) // a service calls Start or RunForever
		if err != nil {
			log.Fatal(err)
		}
		if result.Claimed == 0 {
			break
		}
	}
}
```

It prints:

```text
charging 129
shipping, paid with ch_77
```

The state lives in FerricStore and nowhere else. The SDK keeps no database of its
own, does not store your program's stack, and never runs a handler again to find
out where it was.

## What a handler returns

| Return | The Flow |
|---|---|
| `TransitionTo("ship", payload)` | waits in `ship` for the next worker. A `nil` payload keeps the old one |
| `CompleteWith(result)` | ends as `completed`, with a result |
| `RetryWith("carrier did not answer")` | comes back to this state after a wait. Give a text or a map, not an `error` value |
| `FailWith("address does not exist")` | ends as `failed`, with no more tries |
| `WaitForChildren(...)` | waits until its [children](children.md) are done |
| `ReleaseWith("wrong region")` | goes back untouched, with no try used up |
| an error, as the second value | as `WorkerOptions.ErrorPolicy` says; a retry unless you set it |
| `nil, nil` | ends as `failed`: this is a mistake, which [the checker](check.md) finds |

If a handler returns `nil` with no error, an invalid outcome (such as a `Priority`
for a FIFO state), or a value the codec or frame/request size limit cannot store,
the worker fails only that Flow and goes on with the rest (with
`ErrorPolicyReturn`, it stops and returns the error instead). Transport,
authentication, backpressure and closed-client failures never fail a Flow.

`TransitionTo` has more to set on the value it returns, such as a time before
which the next step must not start:

```go
workflow.State("ship", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	next := ferricstore.TransitionTo("ask_for_review", nil)
	next.RunAtMS = time.Now().Add(7 * 24 * time.Hour).UnixMilli() // a week later
	return next, nil
})
```

## Workers

`Worker(name, states, options)` works on the states you name, or with `nil` on
all states that have a handler. So one program can do everything, or each step
can have machines of its own:

```go
cashier := workflow.Worker("cashier-1", []string{"charge"}, ferricstore.WorkerOptions{Concurrency: 4})
packers := workflow.Worker("packer-1", []string{"pack", "ship"}, ferricstore.WorkerOptions{Concurrency: 32})
for _, worker := range []*ferricstore.WorkflowWorker{cashier, packers} {
	running := worker.Start(ctx, time.Second)
	defer running.Stop()
}
```

When a worker dies, its Flow comes to the next worker of this type that claims,
also to one that asked for another state. That worker then runs the handler of
the state the Flow is in. When it does not work on that state, it puts the Flow
back: an order whose cashier died comes to a packer, waits in `charge` again, and
goes to the next cashier.

The options are those of [queue workers](queues.md#doing-the-jobs), with the same
three ways to run and to [shut down](production.md#shutting-down).

## Waiting

Move the Flow to a state that no worker claims. A waiting workflow does not
occupy a worker: FerricStore stores the state and releases the claim.

- **For a time:** `RunAtMS` on the transition, as above.
- **For something outside,** such as a payment: a [signal](signals.md) moves it
  on.
- **For other Flows:** [children](children.md).

After the timer, signal or approval makes it runnable, any available worker can
claim a fresh lease and continue. If no worker is running, the Flow stays until
one is.

## Steps that happen once

A worker charges a card, and dies before it could move the order to the next
state. The next worker charges the card again. A **durable step** makes the gap
small: the result is stored together with the move, and a worker that takes over
gets the stored result and does not run the function again.

```go
charge := func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	step, err := w.Step(ctx, "charge-card:v1", func() (any, error) {
		return chargeCard(ctx, w.ID()+":charge-card:v1") // the provider's idempotency key
	}, "charged")
	if err != nil {
		return nil, err
	}
	return step.OutcomeOr(ferricstore.TransitionTo("ship", step.Result())), nil
}
workflow.State("charge", charge)
workflow.State("charged", charge) // where a worker that takes over begins
```

What happens, in order:

1. The first time, the function runs, and its result is stored with the move from
   `charge` to `charged`. `OutcomeOr` then says that the Flow has moved.
2. The Flow is now in `charged`, and the next claim calls the same handler. The
   step finds its stored result and does not run the function. `OutcomeOr` returns
   what you gave it: on to `ship`.

The step name is a stable replay identity: it must not change between retries,
nor when you deploy. Change the `v1` when the step itself becomes another one.
External providers still need a stable idempotency key, because the process can
stop after the card was charged and before the result reaches FerricStore.

A step holds the Flow for the `LeaseMS` of the worker, from the moment it stores
something, and the worker extends that lease like any other.

### Without a workflow worker

`Client.Step` does the same for a job you claimed yourself, and `Client.Advance`
stores a move alone, for a step without a result. Claim with `IncludeState`, so
that the job knows which state it was in; both return the job with its new
tokens, and hold it for 30 seconds from then on:

```go
claimed, err := client.ClaimJobs(ctx, ferricstore.ClaimDueOptions{
	Type: "order", State: "charge", Worker: "cashier-1", IncludeState: true,
})
if err != nil || len(claimed) == 0 {
	return err
}
order, receipt, err := client.Step(ctx, claimed[0], "charge-card:v1", func() (any, error) {
	return chargeCard(ctx, claimed[0].ID+":charge-card:v1")
}, "charged")
if err != nil {
	return err
}
slog.Info("charged", "receipt", receipt)
order, err = client.Advance(ctx, order, "notify")
if err != nil {
	return err
}
_, err = client.Complete(ctx, ferricstore.CompleteOptions{
	ID: order.ID, PartitionKey: order.PartitionKey,
	LeaseToken: order.LeaseToken, FencingToken: order.FencingToken,
})
```

`StepContinue` remains available only as a deprecated low-level migration API. Use
`Advance` for a state alone, and `Step` for a result.

### Clocks

The server's clock counts. The SDK sends no time of its own with a single command
or a claim, unless you set `NowMS`, which is for tests. Only the `...Many` calls send
your machine's time, and `ferricstore2` ignores client timestamps unless started with
`--client-clock true` for tests.

A deadline that ends a request is a limit to your waiting; it does not prove that
the change was not made. The SDK then reports `ErrDurableMutationUncertain`, and a
worker reads or claims the Flow again instead of applying an old decision. This is
the same over native TCP, HTTP/1.1 and HTTP/2.

## In order

The messages of one conversation must be answered one after the other. Make the
state FIFO, and the conversation the partition: then only one Flow of a partition
is worked on at a time, the oldest first, retries included.

```go
answer := func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	return ferricstore.CompleteWith("hello"), nil
}
messages := ferricstore.NewWorkflowClient(client).Workflow("chat-message", "answer")
messages.State("answer", answer, ferricstore.FlowStatePolicy{Mode: ferricstore.FlowStateModeFIFO})

// Once, when you deploy.
if _, err := messages.InstallPolicy(ctx, ferricstore.PolicyOptions{}); err != nil {
	return err
}
_, err := messages.Start(ctx, "message-9", "are you there?", ferricstore.CreateOptions{
	PartitionKey: "conversation-7",
})
if err != nil {
	return err
}
```

A FIFO state needs a `PartitionKey` and takes no `Priority`. The order holds
within `(type, state, partition)`, so a worker with a `Concurrency` above 1 still
works on many conversations at once.

## Policies

`InstallPolicy` stores what holds for every Flow of the type: retries, FIFO
states, time limits, what can be searched, and optional
[S3 archiving](archive.md). See [Retries and errors](retries.md#the-policy) for
the settings and for changing one safely.

Workflow workers also accept `PreferStates`, `PreferStatesFunc`, and opt-in
`WorkerPool` on `WorkerOptions` (see
[Preferred states and worker pools](queues.md#preferred-states-and-worker-pools)).

## Next

[Check a workflow](check.md) ·
[Children and fan-out](children.md) ·
[Signals](signals.md) ·
[History](history.md) ·
[examples/state_workflow](../examples/state_workflow/main.go)
