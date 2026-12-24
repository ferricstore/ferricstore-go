# Push subscriptions

A worker normally asks "is there work?" again and again, and a job waits until the next
question. With a push subscription the server sends jobs the moment they are due, already
claimed for you. Use it for many short jobs, or when a job must start within milliseconds. For
most work a [queue worker](queues.md) is simpler: it also reads payloads, retries, and goes on
after a lost connection.

Needs `ferricstore2` 0.2.2 or newer and a native connection to one node.

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

func main() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()
	for _, id := range []string{"push-thumbnail-1", "push-thumbnail-2"} {
		if _, err := client.Create(ctx, ferricstore.CreateOptions{ID: id, Type: "push-thumbnail"}); err != nil {
			log.Fatal(err)
		}
	}

	subscription, err := client.OpenPushSubscription(ctx, ferricstore.PushSubscriptionOptions{
		Claim:          ferricstore.ClaimDueOptions{Type: "push-thumbnail", Worker: "gpu-1", LeaseMS: 60_000},
		InitialCredits: 200, // so many jobs may be under way
		MaxBatch:       50,
	})
	if errors.Is(err, ferricstore.ErrFlowPushUnsupported) {
		log.Fatal("this server cannot push: use a queue worker")
	}
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = subscription.Close(context.Background()) }()

	for done := 0; done < 2; { // a service goes on for ever
		batch, err := subscription.Next(ctx)
		if err != nil {
			log.Fatal(err)
		}
		if _, err := client.CompleteMany(ctx, ferricstore.CompleteManyOptions{Items: batch}); err != nil {
			log.Fatal(err)
		}
		if err := subscription.GrantCredits(ctx, len(batch)); err != nil {
			log.Fatal(err)
		}
		done += len(batch)
		fmt.Println("finished", done)
	}
}
```

## Credits

You decide how many jobs may be under way. The server sends as many as it has credits for, and
then waits. After a batch is done, `GrantCredits` with its size keeps the number the same. A
worker that stops giving credits gets no more jobs, and cannot be flooded.

Each job holds a lease of `LeaseMS` from the moment it was sent. Do not ask for more than you
can finish in that time.

## What is different from a claim

- Jobs come without their payload. Read it with `Client.Get` when you need it.
- `Claim` takes `Type`, `Worker`, `State`, the partitions, `LeaseMS`, `Priority` and the
  [preferred partitions](queues.md#taking-some-work-first). With `Limit`, `BlockMS`, `States`,
  `Payload` or `Values` the subscription is refused.

## When it ends

A subscription lives on one connection. `Next` first returns the batches that have arrived, and
then says why it ended:

| Error | What to do |
|---|---|
| `ErrFlowPushConnectionLost` | open a new subscription. Unfinished jobs come back when their leases end |
| `ErrFlowPushClosed` | nothing: you closed it |
| a `NativeError` | the server ended it, for example because another node leads now. Open a new one |

Over HTTP, on FerricStore, and with a topology client, `OpenPushSubscription` returns
`ErrFlowPushUnsupported`.

## Wake events on FerricStore

The FerricStore server cannot push jobs, but it can tell you that there are some. Use the event
to end a pause early, and then claim as usual: an event is a hint, and may get lost.

```go
events, err := client.OpenPubSub()
if err != nil {
	return err
}
defer events.Close()
_, err = events.SubscribeFlowWake(ctx, ferricstore.FlowWakeSubscriptionOptions{
	Type: "email", State: "queued", Limit: ferricstore.Int(100),
})
if err != nil {
	return err
}
for {
	waiting, stop := context.WithTimeout(ctx, 30*time.Second)
	event, err := events.NextEvent(waiting)
	stop()
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if err == nil && event.Name != "FLOW_WAKE" {
		continue
	}
	// Woken, or 30 seconds are over: look for work either way.
	if _, err := worker.RunOnce(ctx); err != nil {
		return err
	}
}
```

Use one consumer of shared events for each client, because several would take events from each
other. The buffer has an end: when your program is too slow, new events are dropped, and
`client.DroppedEvents()` counts them.
