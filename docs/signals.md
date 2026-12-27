# Signals

An order waits for its payment. A refund waits for a manager. An import waits for a
partner's webhook. That can take a second or a week, and no worker should sit there
and ask. Put the Flow into a state that nobody claims, and send it a **signal** when
the thing happens: the signal is written into the Flow's history, can bring data, and
moves the Flow on.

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

	orders := ferricstore.NewWorkflowClient(client).Workflow("signals-order", "ask_for_payment")
	orders.State("ask_for_payment", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		fmt.Println("sending the payment link")
		return ferricstore.TransitionTo("awaiting_payment", nil), nil // has no handler
	})
	orders.State("pack", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		order, err := w.Client.Get(ctx, w.ID(), w.PartitionKey(), []string{"receipt"})
		if err != nil {
			return nil, err
		}
		fmt.Println("packing, paid with", order.Values["receipt"])
		return ferricstore.CompleteWith(nil), nil
	})
	worker := orders.Worker("orders-1", nil, ferricstore.WorkerOptions{})

	if _, err := orders.Start(ctx, "signals-order-1042", nil, ferricstore.CreateOptions{}); err != nil {
		log.Fatal(err)
	}
	if _, err := worker.RunOnce(ctx); err != nil {
		log.Fatal(err)
	}

	// Later, in the handler of the payment provider's webhook.
	_, err := client.Signal(ctx, ferricstore.SignalOptions{
		ID:             "signals-order-1042",
		Signal:         "paid",
		IdempotencyKey: "evt_8821", // the provider's id of the event
		IfStates:       []string{"awaiting_payment"},
		TransitionTo:   "pack",
		NamedValues:    ferricstore.NamedValues{Values: map[string]any{"receipt": "ch_77"}},
	})
	if err != nil {
		log.Fatal(err)
	}
	if _, err := worker.RunOnce(ctx); err != nil {
		log.Fatal(err)
	}
}
```

It prints:

```text
sending the payment link
packing, paid with ch_77
```

## The options

| Option | What it is for |
|---|---|
| `Signal` | what happened, in a word of your own: `paid`, `approved`, `file_arrived` |
| `IfStates` | with `TransitionTo`: the states it may move the Flow from. In any other one the signal is refused, and nothing changes. A signal that moves nothing is not checked |
| `TransitionTo` | the state to move to. It needs `IfStates`. Left out, the signal is only written down |
| `IdempotencyKey` | the event's own id. Webhooks come twice; the second one then changes nothing |
| `Values` | [named values](values.md#named-values) to leave with the Flow |
| `RunAtMS` | with a move: do not start the next step before this time |

A signal needs no lease, so a web server can send one. If the state is not the
expected one, the error says `state mismatch` (or `wrong state`): often the
visitor paid twice, or cancelled in the meantime.

A repeated signal with the same `IdempotencyKey` is answered like the first one
on `ferricstore2`. If the Flow has moved on under a different signal, treat
`state mismatch` as already progressed.

## Giving up after a while

A payment link is good for a day. Let the waiting state come due by itself, and
have a worker for it that cancels the order:

```go
workflow.State("ask_for_payment", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	wait := ferricstore.TransitionTo("awaiting_payment", nil)
	wait.RunAtMS = time.Now().Add(24 * time.Hour).UnixMilli()
	return wait, nil
})
workflow.State("awaiting_payment", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	return ferricstore.FailWith("not paid within a day"), nil // due: no signal came
})
```

A signal that comes in time moves the order on, and the handler for
`awaiting_payment` never sees it.

## Waking a worker

A signal delivers a durable event directly to a specific Flow. To receive newly
due work across a type the moment it becomes runnable, use [push](push.md).

## Next

[Workflows](workflows.md) ·
[Approvals](governance.md#approvals) ·
[examples/signals](../examples/signals/main.go)
