# Production

What to decide before real work depends on it: how a worker survives a restart of
the server and a deploy of its own, how long a lease is, what happens when a step
runs twice, and what to watch. Read it when your first worker runs on your laptop
and is about to run somewhere else.

A worker service that finishes its current batch before exiting:

```go
package main

import (
	"cmp"
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

func sendMail(ctx context.Context, job ferricstore.FlowRecord) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second) // no mail takes longer
	defer cancel()
	slog.InfoContext(ctx, "sending", "job", job.ID)
	return nil
}

func main() {
	client, err := ferricstore.NewClientFromURL(
		cmp.Or(os.Getenv("FERRICSTORE_URL"), "ferric://127.0.0.1:6388"))
	if err != nil {
		slog.Error("FERRICSTORE_URL makes no sense", "error", err)
		os.Exit(1)
	}
	defer func() { _ = client.Close() }()

	host, _ := os.Hostname() // the worker's name in the history
	worker := ferricstore.NewQueueClient(client).Queue("production-mail").
		Worker(host, sendMail, ferricstore.WorkerOptions{Concurrency: 16, BatchSize: 16})

	stopping, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	for {
		// Not the signal's context: what was claimed is also finished.
		result, err := worker.RunOnce(context.Background())
		pause := time.Duration(0)
		switch {
		case err != nil:
			slog.Error("claiming or settling failed", "error", err)
			pause = 5 * time.Second
		case result.Claimed == 0:
			pause = time.Second
		default:
			slog.Info("batch done", "completed", result.Completed, "retried", result.Retried)
		}
		select {
		case <-stopping.Done():
			return
		case <-time.After(pause):
		}
	}
}
```

After the signal it finishes what it has and claims nothing new. `RunForever` and
`Start` make the loop for you, and cancel the running handlers when their context
ends. Both go on when the server was gone for a while: they ask again, first after
100 milliseconds and later every five seconds, and tell your logger. They return an
error when going on would not help: a wrong password, or a server that was never
reached.

Run workers as programs of their own, next to the web server and not inside its
request handlers. The web server only creates Flows. Both agree on the names of
types and states, and on the codec.

## Leases

A lease is how long the server waits for a worker that says nothing, before it
gives the Flow to another one. A worker extends the leases of all Flows it holds
each third of that time, until their handlers are done. So `LeaseMS` does not limit
how long a handler may take. It says how long the work of a crashed worker waits:
30 seconds, unless you say otherwise.

Take a longer one when the machines or the network pause for many seconds, and a
shorter one when the work of a crashed worker must go on soon.

When a lease runs out all the same, because the machine slept or was cut off, the
slow worker's answer is refused with `ERR stale flow lease`. Nothing is wrong with
the Flow: somebody else has it. The worker counts it in `Lost` and goes on.

`LeaseRenewal: ferricstore.Bool(false)` turns this off. Then a Flow whose handler
takes longer than `LeaseMS` goes to another worker, while the first one still works
on it.

A loop of your own, without a worker of this package, extends the lease itself:

```go
jobs, err := client.ClaimDue(ctx, ferricstore.ClaimDueOptions{Type: "film", Worker: "encoder-1", LeaseMS: 30_000})
if err != nil || len(jobs) == 0 {
	return err
}
job := jobs[0]
working, done := context.WithCancel(ctx)
defer done()
go func() {
	every := time.NewTicker(10 * time.Second) // a third of the lease
	defer every.Stop()
	for {
		select {
		case <-working.Done():
			return
		case <-every.C:
		}
		_, err := client.ExtendLease(working, job.ID, job.LeaseToken, job.FencingToken, 30_000, job.PartitionKey)
		if err != nil && strings.Contains(err.Error(), "stale flow lease") {
			done() // another worker has it now: stop the work
			return
		}
	}
}()
_, err = encodeVideo(working, job.Payload)
```

## Shutting down

A deploy stops your workers in the middle of their work. What they hold should not
wait for its leases, and should not lose a try. There are three ways.

**Drain** gives back what is not finished:

```go
stopping, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
defer stop()

// Not the signal's context: a drain needs its handlers to go on.
running := worker.Start(context.Background(), time.Second)
<-stopping.Done()
result, err := running.Drain(ferricstore.DrainOptions{Timeout: 25 * time.Second, Reason: "deploy"})
if err != nil {
	return err
}
slog.Info("stopped", "completed", result.Completed, "handed back", result.Released)
```

1. No more Flows are claimed.
2. Claimed Flows whose handler has not started go back at once, and other workers
   can take them.
3. Running handlers may finish, until `Timeout` is over. The default of 25 seconds
   is below the 30 that Kubernetes and most cloud machines give.
4. What still runs then has its context cancelled and goes back too. Whatever such
   a handler returns is ignored.

A Flow that went back has not used up a try. A policy allows it 100 times in a row
(`MaxReleases`); one more counts as a retry.

**Finish the batch:** the program at the top of this page. It
claims nothing new after the signal, and ends when the last handler does. Give the
machine more time than your slowest batch.

**Stop** cancels the context of the running handlers and does not wait for their
work. What they held comes back when its leases end. Use it when stopping quickly
matters more than a few seconds of delay.

**Temporary login expiry:** workers authenticated with a self-renewable
temporary login (`MaxSeconds` set) automatically extend their login in the
background using monotonic, clock-skew-safe scheduling. When the server's
`MaxExpiresAtMs` ceiling is reached (or the login is revoked), the worker enters
graceful drain automatically, finishes held Flows, invokes `OnLoginExpiring`
once, and exits cleanly. See [Security and temporary logins](security.md).

A handler can also give a single Flow back, because this machine cannot do it now:

```go
transcribe := func(ctx context.Context, job ferricstore.FlowRecord) error {
	if !strings.HasPrefix(job.PartitionKey, "model:whisper") {
		later := ferricstore.ReleaseWith("wrong model")
		later.RunAtMS = time.Now().Add(5 * time.Second).UnixMilli() // not to me again at once
		return later
	}
	return nil
}
```

## When a step runs twice

A worker can do the work and die before it says so. The Flow comes back, and the
work is done again. So give every system outside a key that is the same both times,
made of the Flow's id and the step:

```go
receipt, err := chargeCard(ctx, job.ID+":charge")
if err != nil {
	return err
}
slog.Info("charged once, however often this runs", "receipt", receipt)
```

Do not put the attempt or the fencing token into that key: those change with every
try. [Concepts](concepts.md#a-step-can-run-twice) lists the other means: durable
steps for workflows, and effects for systems that take no key.

The same holds for creating Flows. Use an id that says what the work is, and
`Idempotent`, so that a request sent twice makes one Flow.

## What to watch

| Watch | Because | How |
|---|---|---|
| Flows that wait | they grow when there are too few workers | a count, below |
| failed Flows | each one is a customer without an answer | [`Client.Failures`](retries.md#failed-flows) |
| `Retried` of the worker's result | a service you call is in trouble | log it, as above |
| `Lost` of the worker's result | another worker took the Flow over: this machine was asleep or cut off, or its work is done twice | log it too |
| `client.DroppedEvents()` | your program reads messages too slowly | only with Pub/Sub |

```go
waiting, err := client.FlowQuery(ctx, `
	FROM runs WHERE partition_key = @tenant AND type = 'order' AND state = 'charge'
	RETURN COUNT`, map[string]any{"tenant": "tenant-a"})
if err != nil {
	return err
}
if waiting.Count != nil {
	slog.Info("waiting to be charged", "orders", *waiting.Count)
}
```

**Prometheus.** `ferricstore2` serves `/metrics`, `/health/live` and
`/health/ready` itself when it is started with `--health-port`.

## Before you go live

- The address and the password come from outside the program, and the connection has
  [TLS](configuration.md#tls-with-your-own-authority) unless the network is yours alone.
- Every handler has a time limit of its own. The worker extends its lease for as long
  as it runs, so a handler that hangs keeps its Flow.
- What a handler does outside has an idempotency key.
- [The checker](check.md) runs in your CI, and you looked at what it recommends.
- The [policy](retries.md#the-policy) of each type is installed by the deploy, with
  a state for a person where one has to look.
- Workers finish or drain within the time the machine gives them.
- Somebody hears about failed Flows.
- You have killed a worker in the middle of its work once, and seen what happens.
