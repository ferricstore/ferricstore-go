# Testing

Test queues and workflows against a real server, not against a mock: a mock agrees
with whatever you believed. A real one starts in a moment, for one test, and leaves
nothing behind.

Here is a workflow and its test, in one file:

```go
package orders

import (
	"bufio"
	"context"
	"os/exec"
	"slices"
	"strings"
	"testing"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

// Orders takes the services it calls as parameters, so that a test can pass its own.
func Orders(client *ferricstore.Client, charge func(ctx context.Context, order string) error) *ferricstore.Workflow {
	orders := ferricstore.NewWorkflowClient(client).Workflow("order", "charge")
	orders.State("charge", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		if err := charge(ctx, w.ID()); err != nil {
			return nil, err
		}
		return ferricstore.TransitionTo("ship", nil), nil
	})
	orders.State("ship", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		return ferricstore.CompleteWith(map[string]any{"parcel": "ZX-81"}), nil
	})
	return orders
}

func TestAnOrderIsChargedOnce(t *testing.T) {
	ctx := t.Context()
	client := startNode(t)
	var charged []string
	orders := Orders(client, func(_ context.Context, order string) error {
		charged = append(charged, order)
		return nil
	})
	if _, err := orders.Start(ctx, "order-7", nil, ferricstore.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	worker := orders.Worker("test", nil, ferricstore.WorkerOptions{ErrorPolicy: ferricstore.ErrorPolicyReturn})
	for {
		result, err := worker.RunOnce(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if result.Claimed == 0 {
			break
		}
	}

	order, err := client.Get(ctx, "order-7", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if order.State != "completed" || !slices.Equal(charged, []string{"order-7"}) {
		t.Errorf("the order is %s, charged: %v", order.State, charged)
	}
}

// startNode gives a test a server of its own. It ends with the test.
func startNode(t *testing.T, flags ...string) *ferricstore.Client {
	t.Helper()
	node := exec.Command("ferricstore2", append([]string{"--host", "127.0.0.1", "--port", "0",
		"--data-dir", t.TempDir(), "--stop-with-stdin", "true"}, flags...)...)
	stdin, err := node.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := node.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = stdin.Close() // this ends it
		_ = node.Wait()
	})

	ready, err := bufio.NewReader(stdout).ReadString('\n') // READY port=53124 shards=8
	if err != nil {
		t.Fatal("ferricstore2 did not start: ", err)
	}
	port, _, _ := strings.Cut(strings.TrimPrefix(ready, "READY port="), " ")
	client := ferricstore.NewClient("127.0.0.1:"+port, ferricstore.WithCodec(ferricstore.JSONCodec{}))
	t.Cleanup(func() { _ = client.Close() })
	return client
}
```

`ferricstore2` has to be on the `PATH`: [Getting the binary](embedded.md#getting-the-binary)
says where it comes from.

## Drive the workers yourself

`Start` and `RunForever` work until they are stopped, which a test does not want.
`RunOnce` claims once, runs the handlers, and returns what it did. A workflow needs
one round for each step: repeat until nothing is claimed, as above.

## See the error

A worker turns an error of a handler into another try. A test wants to see it. With
`ErrorPolicyReturn`, as above, `RunOnce` returns the error.

## Skip the waiting

A reminder after an hour, tested in a moment. Start the node with `--client-clock true`,
so that it believes the time you give, and claim with a worker whose clock is ahead:

```go
func TestAReminderAfterAnHour(t *testing.T) {
	ctx := t.Context()
	client := startNode(t, "--client-clock", "true")
	inAnHour := time.Now().Add(time.Hour).UnixMilli()
	trials := ferricstore.NewWorkflowClient(client).Workflow("trial", "started")
	trials.State("started", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		next := ferricstore.TransitionTo("remind", nil)
		next.RunAtMS = inAnHour
		return next, nil
	})
	trials.State("remind", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		return ferricstore.CompleteWith(nil), nil
	})
	if _, err := trials.Start(ctx, "trial-1", nil, ferricstore.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	for _, step := range []struct {
		now     int64
		claimed int
	}{{0, 1}, {0, 0}, {inAnHour + 1, 1}} { // the start, too early, the reminder
		result, err := trials.Worker("test", nil, ferricstore.WorkerOptions{NowMS: step.now}).RunOnce(ctx)
		if err != nil || result.Claimed != step.claimed {
			t.Fatalf("claimed %d, want %d: %v", result.Claimed, step.claimed, err)
		}
	}
}
```

Without this flag the node goes by its own clock and ignores `NowMS`. Never set it for
real work.

Test retries in the same way: let the first try return an error, then claim with a
later `NowMS`.

## Give each test its own data

- A node starts fast enough to give every test one. When you share it between tests, use
  other IDs or another partition in each.
- On a server that several people use, put something random into the type, so that two
  runs do not take each other's jobs.

## Test the crash

What happens when a worker dies in the middle? Claim a job, do not finish it, and let
the lease run out:

```go
_, err := client.ClaimJobs(ctx, ferricstore.ClaimDueOptions{Type: "email", Worker: "crashed", LeaseMS: 1_000})
if err != nil {
	return err
}
time.Sleep(1_100 * time.Millisecond)

again, err := client.ClaimJobs(ctx, ferricstore.ClaimDueOptions{Type: "email", Worker: "next"})
if err != nil {
	return err
}
fmt.Println(again[0].ID) // the same job
```

Then call your function twice for the same job, and look whether anything happened
twice that must not. [When a step runs twice](production.md#when-a-step-runs-twice) shows
how to prevent it.

## See also

- [Check a workflow](check.md): what can be found without running it.
- [An embedded node](embedded.md): the same node inside a program that you ship.
