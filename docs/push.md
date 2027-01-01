# Push subscriptions

A worker normally asks "is there work?" again and again, and a job waits until the next
question. With a push subscription the server sends jobs the moment they are due, already
claimed for you. Use it for many short jobs, or when a job must start within milliseconds. For
most work a [queue worker](queues.md) is simpler: it also reads payloads, retries, and goes on
after a lost connection.

Needs `ferricstore2` (`v0.2.2` or newer) and a native connection to one node.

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
  [preferred partitions and states](queues.md#taking-some-work-first). With `Limit`,
  `BlockMS`, `States`, `Payload` or `Values` the subscription is refused.
- With `ferricstore2` `v0.2.18` or newer, set `WorkerPool` on
  `PushSubscriptionOptions` or call `FlowPushSubscription.UpdatePreferences` to
  update preferred partitions or states live: the SDK opens a replacement server
  subscription with `0` initial credits, routes subsequent `GrantCredits` to it,
  and drains the previous subscription's remaining credits before unsubscribing
  it so leased Flows are never dropped or leaked. Until the previous
  subscription's remaining credits are consumed, up to that many Flows may still
  arrive under the previous preference (preferences are advisory, and draining
  prevents leaking leased Flows). If a pool preference switch is refused or
  times out, the active subscription keeps running and the SDK retries the
  switch on the next heartbeat.

## When it ends

A subscription lives on one connection. `Next` first returns the batches that have arrived, and
then says why it ended:

| Error | What to do |
|---|---|
| `ErrFlowPushConnectionLost` | open a new subscription. Unfinished jobs come back when their leases end |
| `ErrFlowPushClosed` | nothing: you closed it |
| a `NativeError` | the server ended it, for example because another node leads now. Open a new one |

Over HTTP and with a topology client, `OpenPushSubscription` returns
`ErrFlowPushUnsupported`.

When the client authenticates with a self-renewable [temporary login](security.md#zero-config-worker-self-renewal),
`OpenPushSubscription` automatically keeps the login alive in the background.
Once the login reaches its `MAX` lifetime (or is revoked), the subscription
unsubscribes cleanly so buffered batches can finish, returns
`ErrFlowPushClosed` from `Next`, and invokes `OnLoginExpiring` if set.
