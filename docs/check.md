# Check a workflow

A state name with a typing mistake, a `return nil, nil`, a step to a state
without a handler: such mistakes show only when a Flow gets there, and then it
stands still or fails for good. `ferricstore-check` finds them before you run
anything. In the folder of your module:

```bash
go run github.com/ferricstore/ferricstore-go/cmd/ferricstore-check ./...
```

It reads your code. It never runs it, and needs no server. It comes with the
module, so its version is that of your SDK, and it adds no other module to yours.

## An example

This workflow has two mistakes:

```go
package main

import (
	"context"

	"github.com/ferricstore/ferricstore-go"
)

func charge(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	return ferricstore.TransitionTo("pack", nil), nil
}

func pack(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	return ferricstore.TransitionTo("shipp", nil), nil
}

func ship(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	return nil, nil
}

func main() {
	client := ferricstore.NewClient("127.0.0.1:6388")
	orders := ferricstore.NewWorkflowClient(client).Workflow("order", "charge")
	orders.State("charge", charge).State("pack", pack).State("ship", ship)
	orders.Worker("orders-1", nil, ferricstore.WorkerOptions{}).RunOnce(context.Background())
}
```

The checker says:

```text
order (orders.go:23)
  charge -> pack
  pack -> shipp
  shipp  (no handler: nothing here moves it on)
  ship -> failed

orders.go:14: error FLOW001: "pack" goes to "shipp", which has no handler
  why: no worker takes a Flow in this state, so it stays there
  fix: write "ship" if that is what you mean, or add a handler for it. If the Flow waits there on purpose, for a signal or another program, add no handler, which would end the wait: mark the line with // flow: external

orders.go:18: error FLOW007: "ship" returns nil without an error
  why: nil says nothing about what comes next, so the worker fails the Flow for good
  fix: return ferricstore.CompleteWith(nil), nil when the work is done, or an error to try again

1 workflow, 2 errors, 0 warnings, 0 recommendations, 0 suppressed, 0 not checked
```

**Read the first part too.** It shows each state and what can follow it. Compare
it with what you want the workflow to do: that a refund is missing is something
only you can see.

Give it all packages, and not only the one you changed. A handler or a signal in
a package that it does not see is missing for it.

## What it tells

An **error** can be shown from the code. A **warning** may be right: look at it
and decide. When some of the code cannot be read, an error becomes a warning. A
**recommendation** is about work that is
[not safe to run twice](#work-that-may-run-twice). It is advice, and never fails a
run.

| Code | It means | What to do |
|---|---|---|
| FLOW001 | A Flow goes to a state without a handler, or to one that only the server may put it in, such as `completed`. | Correct the name, add the handler, or return `CompleteWith`. When the state [waits](#states-that-wait), say so. |
| FLOW002 | New Flows start in a state without a handler. It points at the workflow, or at the call that starts them, such as `client.Create` with `State: "chrage"` in another program. Without a first state they start in `queued`, and so do [children](children.md) when their `ChildSpec` has no `State`. | Correct the state, or add the handler. |
| FLOW003 | The Flow goes round for ever: nothing on the way completes or fails it. An error when it never waits, and a warning when it does, because a subscription may be made like this. | Return `CompleteWith` or `FailWith` at some point. |
| FLOW004 | A warning: no Flow comes to this state, or its handler never runs because it has a name such as `failed`, where only the server puts a Flow. | Go to it from another state, or change the name. Keep it as long as older Flows may be in it. |
| FLOW005 | A warning: the name of the next state is computed, so it cannot be checked. | Write the names out, with an `if` for each. |
| FLOW006 | A handler makes an outcome with `TransitionTo` or another function, and does not return it. A warning when it called a function of yours and returns something else later. | Return it. |
| FLOW007 | A handler returns `nil` without an error. The worker then fails the Flow for good. | Return `CompleteWith(nil), nil` when the work is done, or an error to try again. |
| FLOW101 | A recommendation: a call that does something each time, such as `http.Post`, without an idempotency key. | Send `w.ID()+":<state>"` as the key. When the service takes none, reserve an [effect](governance.md#effects). |
| FLOW102 | A recommendation: an idempotency key made with `uuid.New()`, `rand`, `time.Now()` or the like. A second run sends another key, so the call counts as a new one. | Make it from `w.ID()`, so that a second run sends the same key. |
| FLOW103 | A recommendation: SQL that changes a number by an amount, such as `x = x + 1`. For an `INSERT` without a conflict clause it is a question: a unique constraint may protect it, and the checker does not see your tables. | [Save a key](#a-change-in-a-database) in the same transaction as the change. |
| FLOW000 | A warning: a `// flow:` comment that does nothing. | Write it as shown below. |

It follows `TransitionTo`, `Step`, `Advance`, `WaitForChildren`, signals,
`ExhaustedTo` of a retry policy, and functions of your own that a handler calls.
Names of states may be constants or in a table such as `next[answer]`, and
handlers may be functions, methods, or made by a function such as
`logged(handler)`.

## Work that may run twice

A worker can stop after a handler charged a card and before the Flow moved on. The
handler then runs again. FLOW101, FLOW102 and FLOW103 show places where the second
run does the work again.

The key is what makes the second run harmless, so it has to be right for the
place:

- **The same on each run.** `w.ID()` and the name of the state are. The attempt,
  the time and the fencing token are not.
- **Another one for each piece of work.** Two calls in one state need two keys. In
  a loop, add the id of the item.
- **With the round, when a Flow comes to a state again on purpose**, such as each
  month. Count the rounds in a [value](values.md) of the Flow, and add it to the
  key. Without it, the second month is taken for a repeat and is not billed.
- **With `w.PartitionKey()`, when you use partitions.** Two of them can have a Flow
  with the same id.

The `fix:` line says which of these count at that place.

### A change in a database

Save the key in the same transaction as the change, in a column where it is
unique. Make the change only when the key was new:

```go
package shop

import (
	"context"
	"database/sql"

	"github.com/ferricstore/ferricstore-go"
)

// Packing takes a cup from the stock once for each order, however often its
// handler runs. The table "done" has one column, "key", which is unique.
func Packing(client *ferricstore.Client, shop *sql.DB) *ferricstore.Workflow {
	packing := ferricstore.NewWorkflowClient(client).Workflow("packing", "pack")
	return packing.State("pack", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		tx, err := shop.BeginTx(ctx, nil)
		if err != nil {
			return nil, err
		}
		defer tx.Rollback() // does nothing after the Commit

		saved, err := tx.ExecContext(ctx, "INSERT INTO done (key) VALUES ($1) ON CONFLICT DO NOTHING", w.ID()+":pack")
		if err != nil {
			return nil, err
		}
		isNew, err := saved.RowsAffected()
		if err != nil {
			return nil, err
		}
		if isNew == 1 {
			if _, err := tx.ExecContext(ctx, "UPDATE stock SET amount = amount - 1 WHERE item = 'cup'"); err != nil {
				return nil, err
			}
		}
		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return ferricstore.CompleteWith(nil), nil
	})
}
```

Two transactions would not do: a worker that stops between them has saved the key
and not made the change, or the other way round.

### What it knows

**Calls.** The list is short, so that you can trust what is on it: `POST` and
`PATCH` with `net/http` and `resty`; what `stripe-go` makes; mail with `net/smtp`,
`gomail`, `go-mail`, SES of the AWS SDK, `sendgrid` and `resend`; messages and
calls with `twilio`; `PostMessage` of `slack-go`. When a function that it cannot
look into gets the request, it says nothing: that function may set the key.

**SQL** that is written out in the call or in a constant, for the methods of
`database/sql` and those with the same names in other libraries. Text made with
`fmt.Sprintf` and an ORM are not read.

It says nothing about calls that run only when `EffectReserve` said `reserved`,
because they are not made twice. What `w.Step` runs is checked as well: its result
is stored after it ran, and a worker can stop in between.

## States that wait

A Flow that [waits for a person or another system](signals.md) is in a state
without a handler, and that is right. When the signal that moves it on is among
the packages, the checker sees it. When another program sends it, mark the line:

```go
workflow.State("ask", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	return ferricstore.TransitionTo("waiting_for_bank", nil), nil // flow: external
})
```

Do not add a handler to such a state to silence the message. A worker would take
the Flow at once, and nobody would be waited for. `--external waiting_for_bank`
does the same as the comment, for one run.

A wait [with a time limit](signals.md#giving-up-after-a-while) is different: there
the state has a handler, and the Flow goes to it with `RunAtMS`. The handler runs
when the time has come, unless a signal moves the Flow before.

## Keep a message quiet

```go
workflow.State("bill", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) { // flow: ignore FLOW003 until it is cancelled
	next := ferricstore.TransitionTo("bill", nil)
	next.RunAtMS = time.Now().AddDate(0, 1, 0).UnixMilli()
	return next, nil
})
```

The comment names the rules, and counts for its line only.
`// flow: ignore FLOW103 the id is unique` says that a table protects itself. The
last line of the output says how many messages were kept quiet. For FLOW002,
FLOW003 and FLOW004 it belongs on the line that the message points to: the one of
the workflow, of the handler, or of the call that starts the Flow.

## In CI

The exit code is 0 without errors, 1 with errors, and 2 when a package is missing
or does not compile. `go run` itself exits with 1 for both of the last two.
Warnings and recommendations do not fail the run.

```yaml
- uses: actions/setup-go@v5
- run: go run github.com/ferricstore/ferricstore-go/cmd/ferricstore-check ./...
```

`--json` writes `workflows`, `errors`, `suppressed` and `not_checked` as numbers,
`diagnostics` as a list with `code`, `severity` (`error`, `warning` or
`recommendation`), `file`, `line`, `workflow`, `state`, `message`, `why` and `fix`,
`unread` as a list with the `file` and `line` of each place that is not checked and
`what` is there, and `graph` with the states of each workflow.

## With an AI that writes code

An AI does not know of this command unless you tell it. Put this in the
`AGENTS.md` or `CLAUDE.md` of your project:

```markdown
## FerricStore workflows

After each change to a workflow, run
`go run github.com/ferricstore/ferricstore-go/cmd/ferricstore-check ./...`.

1. Compare the states it prints with what the workflow has to do. Look for a step that is missing.
2. Correct each error as its `fix:` line says, and look at each warning. Look at each
   recommendation too: a second run of the handler must not do the work twice. Do what `fix:`
   says when it fits the place. A key that is the same for two payments loses the second one.
3. A state that waits for a signal or a person has no handler. Mark it `// flow: external`. Only
   when the wait has a time limit, go there with `RunAtMS` and write a handler for what happens
   when the time is over. This needs no second workflow.
4. When you add `// flow: ignore`, write the reason in the comment and tell me.
5. No errors means that the states fit together. It does not mean that the code is right: run
   the tests as well.
```

## What it cannot tell

- **Whether a step can run twice without harm.** It recommends a key where it
  knows the call. It does not know every service, does not see your tables, and
  does not look at the handlers of a [queue](queues.md). No recommendations does
  not mean that a second run is safe. Give every outside service an
  [idempotency key](production.md#when-a-step-runs-twice).
- **Whether a key is the right one.** It sees that a call gets a key and that the
  key stays the same, not that it belongs to this piece of work.
- **Whether the workflow does the right thing.** It knows the way from state to
  state, not what you want.
- **What is decided while the code runs.** It lists the places where it could not
  read on under `not checked`, such as a computed name or a function in another
  module, and shows a `?` as the way on. These are not mistakes: look at them
  yourself.
- It follows both sides of every `if`, so it may show a way that never happens.

## Next

[Workflows and states](workflows.md) ·
[Signals](signals.md) ·
[Troubleshooting](troubleshooting.md)
