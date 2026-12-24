# Budgets, limits, circuits, approvals and effects

Work that spends money, writes to other systems or acts for a person needs more than
a queue: stop at a budget, do not flood a service, ask first, do not pay twice. The
server keeps the books for that next to the Flows, so every worker on every machine
sees the same answer.

| You want to | Use |
|---|---|
| spend no more than so much an hour: tokens, cents, text messages | a [budget](#budgets) |
| let only so many run at once: connections, calls, GPU jobs | a [limit](#limits) |
| stop calling a service that is down | a [circuit](#circuits) |
| ask a person first, and record what they said | an [approval](#approvals) |
| do something outside once, though the step may run twice | an [effect](#effects) |

**The server keeps the books; your workers act on them.** An approval that is granted
moves no Flow, and an open circuit blocks no claim. Your code asks, and does what the
answer says. The one thing the server enforces by itself is the
[`running` limit](#flows-of-a-type) of a type's policy.

An assistant that answers with a paid model, and stays under a budget:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

func main() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	const budget = "governance-tokens"
	perHour, hour := int64(1_000_000), int64(time.Hour/time.Millisecond)
	for _, question := range []string{"governance-chat-1", "governance-chat-2"} {
		// Before the call: set aside what it may cost at most.
		_, err := client.BudgetReserve(ctx, budget, 4_000, &perHour, &hour, question, nil)
		if err != nil {
			log.Fatal("no budget left this hour: ", err)
		}
		tokens := int64(1_250) // call the model here
		// After it: say what it did cost. The rest is free again.
		after, err := client.BudgetCommit(ctx, budget, question, tokens, map[string]any{"model": "small"}, nil)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("left this hour:", after.Remaining)
	}
}
```

It prints:

```text
left this hour: 998750
left this hour: 997500
```

A **scope** is a name of your own for what is counted, such as `openai`, `refunds` or
`tenant-a:mail`.

## Budgets

A budget is an amount for each window of time, in whichever whole unit you like.
Because every worker reserves *before* it spends, ten of them together stay below it,
also while their calls still run.

- `BudgetReserve` needs the limit and the window the first time a scope is used. The
  reservation id is yours: the same one again reserves nothing more, so a retry is
  safe.
- `BudgetCommit` says the real cost, which may be more than was reserved.
- `BudgetRelease` gives the whole reservation back, because the call was never made.
- A reservation that is neither committed nor released counts until the window ends.

When a budget is used up, let the Flow come back later:

```go
workflow.State("answer", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	limit, hour := int64(1_000_000), int64(time.Hour/time.Millisecond)
	_, err := w.Client.BudgetReserve(ctx, "llm-tokens", 4_000, &limit, &hour, w.ID()+":answer", nil)
	if err != nil {
		later := ferricstore.RetryWith("no budget left: " + err.Error())
		later.RunAtMS = time.Now().Add(15 * time.Minute).UnixMilli()
		return later, nil
	}
	return ferricstore.CompleteWith("the answer"), nil
})
```

`BudgetGet` and `BudgetList` read them, for a report or a warning.

## Limits

### Flows of a type

To let only five videos of a type encode at once, over all workers, set a `running`
limit in the type's policy. The server then hands out no more than that, and nobody
has to count. This version of the SDK has no option for it, so set it once, when you
deploy, over the [HTTP API](configuration.md#http):

```bash
curl -u default: http://127.0.0.1:8080/v1/commands -H 'content-type: application/json' -d '
{"commands": [{"command": "FLOW.POLICY.SET", "opcode": 542, "payload": {
  "type": "video", "states": {"queued": {"governance": {"limits": {"running": {"limit": 5}}}}}}}]}'
```

FerricStore answers over HTTP only to a user with a password, so put the name and the
password of one after `-u` there.

- A claim gets all it asks for or nothing, so give workers of such a type a `BatchSize`
  of 1.
- `Workflow.InstallPolicy` puts back to its default what you do not name, and so takes the
  limit away. Set the limit after it, or pass it `Replace: ferricstore.Bool(false)`.
- A claim over the limit is refused, and that ends `RunForever` with an error. So start it
  again after a moment:

```go
for ctx.Err() == nil {
	if _, err := worker.RunForever(ctx, time.Second); err != nil {
		slog.Info("nothing to do now, or five are encoding", "reason", err)
		time.Sleep(time.Second)
	}
}
```

In a loop of your own, `ferricstore2` can also let the claim wait for its turn: set
`BlockMS` of `ClaimDueOptions` to 0. FerricStore refuses such a claim all the same. With
several workers, FerricStore 0.12.26 may also answer `ERR flow limit record is corrupt`;
the place that claim took is free again when its lease ends.

### Anything else

For connections to an old database, or calls to a provider, use credits. Each process
leases some of them, spends one for each thing it starts, and gives it back:

```go
total := int64(20)  // connections, over all processes
process := int64(0) // a number of its own for each process, below 16
_, err := client.LimitLease(ctx, "old-db", process, 5, 60_000, &total, nil)
if err != nil {
	return err
}
spent, err := client.LimitSpend(ctx, "old-db", process, 1, nil)
if err != nil {
	return err // all five are in use
}
// connect and work here
_, err = client.LimitRelease(ctx, "old-db", ferricstore.LimitReleaseOptions{
	ShardID: process, ReservationIDs: spent.ReservationIDs,
})
if err != nil {
	return err
}
```

- The lease lasts as long as its fourth argument says, in milliseconds. Lease again
  before that to keep the credits; when a process dies they go back by themselves.
- Credits are given back only by the ids that `LimitSpend` returned, not by an
  amount. So nobody can give back what they never took.

## Circuits

The payment provider answers nothing but errors. One worker that notices opens the
circuit, and the others leave the provider alone:

```go
payments, err := client.CircuitGet(ctx, "payments")
if err != nil {
	return err
}
if payments != nil && payments.Status == "open" &&
	time.Now().UnixMilli() < payments.OpenedAtMS+payments.OpenMS {
	return errors.New("payments are down, trying later")
}
if _, err := chargeCard(ctx, "order-1042:charge"); err != nil {
	fiveMinutes := int64(5 * time.Minute / time.Millisecond)
	if _, err := client.CircuitOpen(ctx, "payments", &fiveMinutes, nil, nil); err != nil {
		return err
	}
}
```

A circuit you opened keeps the status `open` until somebody calls `CircuitClose`; that
is why the example looks at the time too. `CircuitOpenWithOptions` stores your rules
for opening one, so that every worker reads the same ones.

On FerricStore, a type's policy can also have a circuit for one kind of
[effect](#effects). Failed effects then open it by themselves, and `EffectReserve` is
refused while it is open.

## Approvals

A refund over 1,000 needs a person. Put the Flow into a state that no worker claims,
and write the question down:

```go
workflow.State("check", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	question := w.ID() + ":refund"
	asked, err := w.Client.ApprovalGet(ctx, question) // a second try may have asked before
	if err != nil {
		return nil, err
	}
	if asked == nil {
		_, err := w.Client.ApprovalRequest(ctx, question, ferricstore.ApprovalRequestOptions{
			FlowID: w.ID(), Scope: "refunds",
			Reason: "1,400 is over the limit of 1,000", RequestedBy: "refund-worker",
			Assignees: []string{"finance"},
		})
		if err != nil {
			return nil, err
		}
	}
	return ferricstore.TransitionTo("awaiting_approval", nil), nil
})
```

Your page lists the open questions, stores the answer, and signals the Flow:

```go
open, err := client.ApprovalList(ctx, ferricstore.ApprovalListOptions{Status: "pending", Scope: "refunds"})
if err != nil {
	return err
}
for _, question := range open {
	fmt.Println(question.ID, question.Reason)
}

// Somebody clicked "approve".
_, err = client.ApprovalApprove(ctx, "refund-88:refund", "ann", "checked the invoice", nil)
if err != nil {
	return err
}
_, err = client.Signal(ctx, ferricstore.SignalOptions{
	ID: "refund-88", Signal: "approved",
	IfStates: []string{"awaiting_approval"}, TransitionTo: "pay",
})
if err != nil {
	return err
}
```

The first answer counts, and a second, different one is refused. The server does not
check that the person is one of the `Assignees`: do that in your page. With
`TimeoutMS` a question that nobody answered becomes `expired`.

## Effects

A worker can crash after it paid and before it said so. The next worker then does the
same Flow again, and must know. So write an effect down before you do it, and its
outcome after:

```go
effect, err := client.EffectReserve(ctx, job.ID, "wire", "bank.transfer", ferricstore.EffectReserveOptions{
	PartitionKey: job.PartitionKey, LeaseToken: job.LeaseToken, FencingToken: &job.FencingToken,
	OperationDigest: "250.00 to account 12-34",
	IdempotencyKey:  job.ID + ":wire",
})
if err != nil {
	return err
}
if effect.Decision == "already_reserved" && effect.Status == "confirmed" {
	return nil // an earlier try paid
}
// "already_reserved" and still "reserved": ask the bank what became of it first.
transfer, err := chargeCard(ctx, job.ID+":wire")
if err != nil {
	return err // it stays "reserved", because we do not know
}
_, err = client.EffectConfirm(ctx, job.ID, "wire", ferricstore.EffectStatusOptions{
	PartitionKey: job.PartitionKey, LeaseToken: job.LeaseToken, FencingToken: &job.FencingToken,
	ExternalID: transfer,
})
if err != nil {
	return err
}
```

- `EffectFail` says that it certainly did not happen, such as a declined card.
- `EffectCompensate` says that it was undone before it was confirmed, such as a room
  that was held and let go.
- Each end is final. To try with another card, or to give the money back, reserve an
  effect with a new key.
- The same key with another `OperationDigest` is refused, so a retry cannot pay
  another amount.

Where the other system takes an idempotency key and you need only the result, a
[durable step](workflows.md#steps-that-happen-once) is less to write.

## Refusals

A refusal here is an answer, not a breakdown. On `ferricstore2` the error is a
`NativeError` whose `Value` is a map with a `code`:

| Code | It means |
|---|---|
| `GOVERNANCE_BUDGET_EXHAUSTED` | the budget has not that much left; `retry_after_ms` says when it starts anew |
| `GOVERNANCE_LIMIT_EXCEEDED` | as many as may run are running |
| `GOVERNANCE_CONFLICT` | it was decided otherwise before |
| `GOVERNANCE_EFFECT_DENIED` | the effect may not be done as asked |

FerricStore 0.12.26 refuses in the same cases, but this SDK cannot read its reason and
returns `ferricstore native map contains duplicate key "code"`. Treat any error as "no".

## Seeing all of it

`GovernanceOverview` reads open questions, budgets, limits and circuits at once, for an
operator's page. `GovernanceLedger` lists what one Flow did and what it was refused.
