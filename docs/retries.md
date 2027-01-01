# Retries and errors

A mail server is busy, an API answers 503, a card is declined. This page is about
what should happen then: which failures are tried again, how often and after what
wait, and what is left for a person. The second half is about errors of the client
itself: which there are, and when a call may be sent again.

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

var errDeclined = errors.New("card declined")

func charge(order string) error {
	if order == "retries-order-2" {
		return errDeclined
	}
	return errors.New("provider answered 503")
}

func main() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer func() { _ = client.Close() }()
	payments := ferricstore.NewWorkflowClient(client).Workflow("retries-payment", "charge")

	// Once, when you deploy: five more tries, after 2, 4, 8 ... seconds. Then
	// a person looks at it, in a state that no worker claims.
	_, err := payments.InstallPolicy(ctx, ferricstore.PolicyOptions{
		Retry: &ferricstore.RetryPolicy{
			MaxRetries: 5, Backoff: "exponential", BaseMS: 2_000, MaxMS: 60_000, ExhaustedTo: "needs_help",
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	payments.State("charge", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		err := charge(w.ID())
		if errors.Is(err, errDeclined) {
			return ferricstore.FailWith(err.Error()), nil // trying again cannot help
		}
		if err != nil {
			return ferricstore.RetryWith(err.Error()), nil // later it may work
		}
		return ferricstore.CompleteWith(nil), nil
	})
	for _, id := range []string{"retries-order-1", "retries-order-2"} {
		if _, err := payments.Start(ctx, id, nil, ferricstore.CreateOptions{Idempotent: ferricstore.Bool(true)}); err != nil {
			log.Fatal(err)
		}
	}
	if _, err := payments.Worker("cashier-1", nil, ferricstore.WorkerOptions{}).RunOnce(ctx); err != nil {
		log.Fatal(err)
	}
	for _, id := range []string{"retries-order-1", "retries-order-2"} {
		payment, err := client.Get(ctx, id, "", nil)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(id, "is in", payment.State)
	}
}
```

It prints:

```text
retries-order-1 is in charge
retries-order-2 is in failed
```

## Which one to say

| What happened | Say | Then |
|---|---|---|
| it may work later: a timeout, a busy service | retry | it comes back after a wait that grows; after the last try it is `failed`, or goes where the policy says |
| it will never work: a card that does not exist | fail | it ends as `failed` at once |
| nothing is wrong, but this worker has to stop | [release](production.md#shutting-down) | another worker takes it at once, and no try is used up |
| nobody wants it any more | `Client.Cancel` | it ends as `cancelled` |
| the worker died | nothing | the lease ends, and another worker takes it |

In a queue handler, returning an error means retry. In a workflow handler, return
`RetryWith` or `FailWith`, or an error, which means what
`WorkerOptions.ErrorPolicy` says. In a loop of your own call `Client.Retry` and
`Client.Fail` with the tokens of the claim.

A Flow whose worker died is taken again without counting as a try. So a job that
kills its worker every time goes round until its `MaxActiveMS` ends; give one to
jobs that can do that.

## The policy

The policy says how all Flows of a type behave. Without one, a Flow is tried 3
more times, after about 1, 2 and 4 seconds, and then is `failed`.

| `RetryPolicy` | What it says | Default |
|---|---|---|
| `MaxRetries` | how many more tries. For 0, also set `MaxRetriesSet` | 3 |
| `Backoff` | how the wait grows: `none`, `fixed`, `linear`, `exponential` | `exponential` |
| `BaseMS` | the first wait, in milliseconds | 1,000 |
| `MaxMS` | the longest wait | 30,000 |
| `JitterPct` | how much each wait varies, in percent, so that a thousand jobs that failed together do not come back together | 20 |
| `ExhaustedTo` | the state after the last try. A state of your own keeps the Flow from ending | `failed` |

One state can have a policy of its own:

```go
_, err := workflow.InstallPolicy(ctx, ferricstore.PolicyOptions{
	Retry: &ferricstore.RetryPolicy{MaxRetries: 5, Backoff: "exponential", BaseMS: 1_000, MaxMS: 60_000},
	StatePolicies: map[string]ferricstore.FlowStatePolicy{
		"call_carrier": {Retry: &ferricstore.RetryPolicy{MaxRetries: 20, Backoff: "fixed", BaseMS: 300_000}},
	},
})
if err != nil {
	return err
}
```

`Workflow.InstallPolicy` replaces what was stored before, so what you deploy is what
holds. Pass `Replace: ferricstore.Bool(false)` to change only what you name.
`Queue.InstallPolicy` and `Client.SetPolicy` change only what you name, unless
`Replace` is true. All of them can refuse to overwrite somebody else's change:

```go
policy, err := client.PolicyGet(ctx, "order", "")
if err != nil {
	return err
}
_, err = client.SetPolicy(ctx, "order", ferricstore.PolicyOptions{
	ExpectedGeneration: ferricstore.Int64(policy.Generation),
	Retry:              &ferricstore.RetryPolicy{MaxRetries: 8},
})
if errors.Is(err, ferricstore.ErrStalePolicyGeneration) {
	slog.Info("somebody changed the policy in between: read it again and decide")
	return nil
}
if err != nil {
	return err
}
```

A generation is at most 9,007,199,254,740,991. The client never repeats such a
write by itself.

## Failed Flows

A failed Flow is kept, 7 days unless you say otherwise, with its error and its
[history](history.md). List them:

```go
failed, err := client.Failures(ctx, "order", ferricstore.ReadOptions{
	PartitionKey: "tenant-a", Count: ferricstore.Int(20),
})
if err != nil {
	return err
}
for _, order := range failed {
	fmt.Println(order.ID, order.State)
}
```

Once the bug is mended, `Client.Rewind` puts one back to the step that broke, and
it runs again from there. See
[the example of Rewind](https://pkg.go.dev/github.com/ferricstore/ferricstore-go#example-Client.Rewind).

## Errors of the client

A call that the server refused changed nothing. The error says why; get at the
details with `errors.As`:

| Error | It means |
|---|---|
| `NativeError` | the server refused a command, over `ferric://` |
| `HTTPError` | the same over `http://`, with the HTTP status |
| `*FlowQueryError` | a [query](queries.md) was refused, with the place and a hint |
| `*ArchiveError` | an [S3 archive](archive.md) refusal such as `ErrArchiveAlreadyExists`, `ErrArchiveNotFound`, `ErrArchiveLaterRunUncertain`, or `ErrArchiveBusy` |
| `*StalePolicyGenerationError` | the policy changed since you read it |
| `*PipelineError` | some commands of a pipeline were refused; it says which |
| `*CompleteItemsError`, `*ReleaseItemsError` | some jobs of a batch were refused; it says which |
| `*HandlerPanicError` | a handler panicked. The worker reports it like an error the handler returned |
| `ErrNil` | there is no answer where one was needed, for example the rank of a member that is not in the set |
| `ErrDurableMutationUncertain` | the connection broke while a step was stored, and nobody knows whether it was |

Messages you will meet, and what they mean, are in
[Troubleshooting](troubleshooting.md#messages-of-the-server).

```go
_, err := client.Create(ctx, ferricstore.CreateOptions{ID: "order-1042", Type: "order", State: "charge"})
var refused ferricstore.NativeError
switch {
case err == nil:
	fmt.Println("stored")
case errors.As(err, &refused):
	fmt.Println("the server said no:", refused.Error())
default:
	fmt.Println("no answer: send it again with Idempotent")
}
```

## Is it safe to send again?

The client connects again by itself, and repeats a command once when it is sure
that it never reached the server. When it is not sure, it returns the error,
because the first one may have run. This is what happens if you send it again:

| Call | The second one | So |
|---|---|---|
| `Create`, `Enqueue`, `Start` | is refused: `ERR flow already exists` | it is there. With `Idempotent` the second one succeeds |
| `Complete`, `Fail`, `Retry`, `Release`, `Transition` | succeeds and changes nothing | safe, with the same tokens |
| `Cancel` | is refused: the Flow has ended | it is cancelled, or ended before |
| `ClaimDue`, `ClaimJobs` | returns other Flows | what the first one took comes back when its lease ends |
| `Signal` | writes a second signal | give an `IdempotencyKey`, and it is written once |
| `SpawnChildren` | makes no more children | safe, with the same group and children |
| `ValuePut` | stores a second value | safe: give it a `TTLMS`, and an unused one goes away |
| `ScheduleCreate` | is refused, unless `Overwrite` is set | it is there |
| `ScheduleFire` | makes a second Flow | look with `ScheduleGet` first |
| `EffectReserve` | says `already_reserved` | safe: this is what effects are for |
| `BudgetReserve`, `BudgetCommit` | answers the same | safe, with the same reservation id |
| `LimitLease`, `LimitSpend` | takes credits again | they come back when the lease ends |

What no server can undo is the work itself, such as the mail that was sent before
the connection broke. See [A step can run twice](concepts.md#a-step-can-run-twice).
