# Concepts

What the words mean, how they fit together, and which feature to reach for. Read
it once before you design a workflow; the other guides use these words without
explaining them again.

FerricStore remembers pieces of work and hands them out. For each one it keeps
what it is, how far it has come, who works on it now and what happened so far.
Your Go program does the work and says how it went. The server does not run your
code, and it does not replay it.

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

	// One Flow: an order that waits to be charged.
	_, err := client.Create(ctx, ferricstore.CreateOptions{
		ID: "concepts-order-1042", Type: "concepts-order", State: "charge",
		Payload: map[string]any{"total": 129}, Idempotent: ferricstore.Bool(true),
	})
	if err != nil {
		log.Fatal(err)
	}

	// A worker claims it: for 30 seconds nobody else can.
	orders, err := client.ClaimDue(ctx, ferricstore.ClaimDueOptions{
		Type: "concepts-order", State: "charge", Worker: "cashier-1", LeaseMS: 30_000,
	})
	if err != nil {
		log.Fatal(err)
	}
	for _, order := range orders {
		fmt.Println("charging", order.ID, "with fencing token", order.FencingToken)

		// The step is done: the order now waits to be packed.
		_, err := client.Transition(ctx, ferricstore.TransitionOptions{
			ID: order.ID, PartitionKey: order.PartitionKey,
			FromState: "running", ToState: "pack", // it is running while a worker holds it
			LeaseToken: order.LeaseToken, FencingToken: order.FencingToken,
		})
		if err != nil {
			log.Fatal(err)
		}
	}

	order, err := client.Get(ctx, "concepts-order-1042", "", nil)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(order.ID, "waits for", order.State)
}
```

It prints:

```text
charging concepts-order-1042 with fencing token 1
concepts-order-1042 waits for pack
```

The [queue](queues.md) and [workflow](workflows.md) workers do the claiming and
moving for you. This is what they do.

## Which feature for which job

| You want | Use |
|---|---|
| to send a mail or resize a picture in the background | a [queue worker](queues.md) |
| a process of several steps: charge, pack, ship | a [workflow](workflows.md) with a state for each step |
| to wait for a payment, a person or a webhook | a state nobody claims, and a [signal](signals.md) |
| to do something tomorrow | `RunAtMS` on [Create](queues.md#later) |
| to do something every night | a [schedule](schedules.md) |
| to split work up and join it again | [children](children.md) |
| to keep spending or outside calls within bounds | a [budget or a limit](governance.md) |
| a person to agree first | an [approval](governance.md#approvals) |
| the messages of one conversation in order | a [FIFO state](workflows.md#in-order), with the conversation as partition |

## Flow

A **Flow** is one piece of work: one order, one mail, one document. It has:

- an **id** that you choose. Take one that says what the work is, such as
  `order-1042`. The id is refused the second time, so a request that is sent
  twice cannot start the work twice;
- a **type**, such as `order`. Workers ask for work by type, and a
  [policy](retries.md#the-policy) holds for a type;
- a **state**, which says what has to happen next;
- a **payload**, the input. When the Flow ends it has a result or an error;
- a **[history](history.md)**: every change with its time and its worker.

A Flow that ended is kept for 7 days unless the server or the Flow's
`RetentionTTLMS` says otherwise, and is then removed with its history.

## State

A state names the step a Flow is *waiting for*. Choose the names yourself; there
is nothing to declare first. An order may go like this:

```text
create ──► charge ──► pack ──► ship ──► completed, failed or cancelled
           ▲    │
           └────┘
         a retry, after a wait
```

While a worker holds the Flow its `State` is `running`, and `RunState` says which
step it is. Three states are ends: `completed`, `failed` and `cancelled`.

Make one state for each step that can fail or wait by itself. Two things that
must be repeated together belong in one state.

## Partition

A **partition** is the group a Flow belongs to: a tenant, a customer, a
conversation. It is optional. Give one, as `PartitionKey`, when

- you want to ask questions about the group: a [query](queries.md) looks into one
  partition;
- workers should take the work of one group, or one at a time in order;
- a user may see only their own: a server-side ACL rule can name partitions.

The partition is then part of the Flow's name. Every call about the Flow must say
it, and the same id in two partitions is two Flows. Pass on the `PartitionKey` of
the claimed job and you never get this wrong.

A claim that names no partition takes only Flows made without one. Say `"ANY"` to
take all:

```go
jobs, err := client.ClaimJobs(ctx, ferricstore.ClaimDueOptions{
	Type: "order", Worker: "cashier-1", PartitionKey: "ANY", Limit: 10,
})
if err != nil {
	return err
}
fmt.Println("claimed", len(jobs))
```

## Lease

What a worker claims is its own for the time of a **lease**: 30 seconds unless
`LeaseMS` says otherwise. If the worker crashes, nobody has to notice: the lease
ends, the Flow is due again, and the next claim takes it.

The workers of this package extend it while a handler runs, so the work may take
longer. A loop of your own calls [ExtendLease](production.md#leases).

## Fencing token

If a worker was only slow and not dead, two workers may believe that they hold the
same Flow. Every claim comes with a new **lease token** and a higher **fencing
token**. What the slow worker still sends carries the old ones and is refused with
`ERR stale flow lease`: it should drop the work.

The fencing token helps your other systems too. A database that remembers the
highest one it saw can refuse a write from a worker that is behind.

## Attempts

**Attempts** counts how often a Flow was tried in vain. A
[retry](retries.md) adds one, and the Flow comes back after a wait that grows.
After 3 retries, unless the policy says otherwise, it ends as `failed`. Handing a
Flow back with [Release](production.md#shutting-down) costs no attempt.

## Priority

`Priority` on a create puts a Flow before others of its type and state. A higher
priority goes first; among equals, the one that has been due the longest. Leave it
out unless some work really is urgent. A state that goes in order (FIFO) takes no
priority.

## A step can run twice

A worker charges a card and then loses power before it can say so. The order is
due again, and the next worker charges the card a second time. No queue can
prevent this, because the card and the order live in two systems. What you can
do:

1. Give the payment provider an idempotency key made of the Flow's id and the
   step, such as `order-1042:charge`. It then charges once.
2. Store the result together with the move to the next state, with a
   [durable step](workflows.md#steps-that-happen-once). That closes the gap
   between two states, and the key above closes the rest.
3. Where the other system takes no key, write down what you are about to do with
   an [effect](governance.md#effects).

What the server does promise is that a Flow *moves* once: one transition, one
result, however many workers tried. The change is on disk before the answer is
sent.

## The server

The SDK targets **`ferricstore2`**, the Rust workflow server (`v0.2.18`). It ships
as one binary, keeps Flows, schedules, governance, FQL queries and forks on disk,
supports `Release`/`Drain`, [push](push.md) delivery, preferred partitions and
states, [worker pools](queues.md#preferred-states-and-worker-pools), and
[S3 archiving](archive.md), and can run standalone, as a 3-node cluster, or as a
[child process](embedded.md) of your program.

`ferricstore2` is workflow-only: it supports all `FLOW.*` commands, `PING`,
`ACL`, `AUTH`, `HELLO`, `FERRICSTORE.CAPABILITIES`, `SHARDS` and `CLUSTER.ROLE`.
Legacy key-value store helpers remain in the Go package only for module API
compatibility and are not supported by `ferricstore2`.
