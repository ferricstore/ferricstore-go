# Queue workers

A queue is for work of one step that should not be done while somebody waits:
send a mail, encode a video, resize a picture, call a slow service. Your web
server adds a job; workers do it, as many at once as you like, and try again when
it fails. For work of several steps use a [workflow](workflows.md).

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
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer func() { _ = client.Close() }()
	pictures := ferricstore.NewQueueClient(client).Queue("queues-picture")

	for _, name := range []string{"cat.png", "dog.png", "broken.png"} {
		_, err := pictures.Enqueue(ctx, "resize:"+name, map[string]any{"file": name, "width": 640},
			ferricstore.CreateOptions{Idempotent: ferricstore.Bool(true)})
		if err != nil {
			log.Fatal(err)
		}
	}

	worker := pictures.Worker("resizer-1", func(ctx context.Context, job ferricstore.FlowRecord) error {
		picture := job.Payload.(map[string]any)
		if picture["file"] == "broken.png" {
			return errors.New("not a PNG file")
		}
		return nil // resize it
	}, ferricstore.WorkerOptions{BatchSize: 50, Concurrency: 8})

	result, err := worker.RunOnce(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("resized", result.Completed, "and will retry", result.Retried)
}
```

It prints:

```text
resized 2 and will retry 1
```

## Adding jobs

`Enqueue` creates one Flow of the queue's type in the state `queued`. When it
returns without an error, the job is on the server's disk.

**The id** says what the work is: `receipt:order-1042`, not a random number. A
second `Enqueue` with the same id is refused, so a form that is sent twice cannot
send two mails. Add `Idempotent: ferricstore.Bool(true)` when the second one is
your own retry and should succeed.

**Many at once.** One request with a thousand jobs costs far less than a thousand
requests:

```go
_, err := queue.EnqueueMany(ctx, []ferricstore.CreateItem{
	{ID: "receipt:order-1041", Payload: "ann@example.com"},
	{ID: "receipt:order-1042", Payload: "bob@example.com"},
}, ferricstore.CreateManyOptions{PartitionKey: "receipts"})
if err != nil {
	return err
}
```

With a `PartitionKey` it is all or nothing: one id that is taken, and none is
added.

### Later

A reminder for tomorrow is a job that is not due yet. It costs nothing while it
waits:

```go
_, err := queue.Enqueue(ctx, "remind:cart-77", "ann@example.com", ferricstore.CreateOptions{
	RunAtMS: time.Now().Add(24 * time.Hour).UnixMilli(),
})
if err != nil {
	return err
}
```

For work that comes back every night, use a [schedule](schedules.md).

### First in line

`Priority` is `0`, `1` or `2`; a higher one is claimed first. A password reset
should not wait behind a newsletter:

```go
_, err := queue.Enqueue(ctx, "reset:user-7", "ann@example.com", ferricstore.CreateOptions{
	Priority: ferricstore.Int64(2),
})
if err != nil {
	return err
}
```

## Doing the jobs

A worker claims due jobs, calls your handler for each, and reports what the
handler returned:

| The handler returns | The job |
|---|---|
| `nil` | is `completed` |
| an error | comes back after a wait, and is `failed` after the last try ([Retries](retries.md)) |
| `ferricstore.ReleaseWith("wrong model")` | goes back at once, with no try used up |

`WorkerOptions` you will want to set:

| Option | What it is for | Left out |
|---|---|---|
| `Concurrency` | how many handlers run at the same time | 1 |
| `BatchSize` | how many jobs one claim takes. Not many more than run at once: the others wait here, while another machine may be idle | 10 |
| `LeaseMS` | how long the jobs of a crashed worker wait for another one. Handlers may take longer: the worker extends the [lease](production.md#leases) | 30,000 |
| `PartitionKey` | the partition to work on, or `"ANY"` for all of them | jobs added without a partition |
| `ErrorPolicy` | what a handler's error means: `ErrorPolicyRetry`, `ErrorPolicyFail`, or `ErrorPolicyReturn` to stop the worker and hand you the error | `ErrorPolicyRetry` |
| `OnLoginExpiring` | optional callback invoked once when a self-renewing [temporary login](security.md#zero-config-worker-self-renewal) reaches its `MAX` lifetime or is revoked and graceful drain begins | nil |

There are three ways to run one:

- `RunOnce(ctx)` handles one batch and returns. For tests and cron jobs.
- `RunForever(ctx, interval)` works until the context ends. When the server is gone,
  it asks again until it is back. An error it returns means that going on would not
  help: a wrong password, or a server that was never reached.
- `Start(ctx, interval)` does the same in the background, and returns a handle
  with `Drain`, `Stop`, `Join` and `Stats`.

The interval is how long to wait when nothing was due. For the shortest wait use
[push](push.md).

A worker service, whole:

```go
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

func sendMail(ctx context.Context, job ferricstore.FlowRecord) error {
	slog.Info("sending", "job", job.ID)
	return nil
}

func main() {
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()
	worker := ferricstore.NewQueueClient(client).Queue("email").
		Worker("mailer-1", sendMail, ferricstore.WorkerOptions{Concurrency: 16, BatchSize: 32})

	stopping, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	result, err := worker.RunForever(stopping, time.Second)
	slog.Info("stopped", "completed", result.Completed, "retried", result.Retried)
	if err != nil && stopping.Err() == nil {
		slog.Error("the server cannot be reached or refused the claim", "error", err)
		os.Exit(1) // the supervisor starts it again
	}
}
```

To stop without leaving jobs behind, see
[Shutting down](production.md#shutting-down).

## Taking some work first

A GPU worker with a model in memory is quick with that model's jobs and slow with
others. Let it take those first, and the others when there are none:

```go
loadedModels := func() []string { return []string{"model:llama", "model:whisper"} }

gpu := queue.Worker("gpu-1", func(ctx context.Context, job ferricstore.FlowRecord) error {
	return nil // run the model
}, ferricstore.WorkerOptions{
	PartitionKey:         "ANY",
	PreferPartitionsFunc: loadedModels, // asked before each claim; best first
	PreferWindowMS:       60_000,
})
if _, err := gpu.RunOnce(ctx); err != nil {
	return err
}
```

- `PreferPartitions` is a fixed list; `PreferPartitionsFunc` returns one that
  changes.
- When the preferred partitions have nothing due, the claim takes the oldest of
  the others.
- A preference orders jobs of one priority. A higher priority still goes first.
- No job is passed over for one that fell due `PreferWindowMS` or more after it.
  The server's default is 60,000.
- At most 16 partitions, and only ones the worker takes from: use
  `PartitionKey: "ANY"`, or list them in `PartitionKeys`. The server refuses
  others. An empty list prefers nothing.

Workflow workers take the same options, and so do `ClaimDueOptions` and
`ReclaimOptions`, for loops of your own. Older servers refuse such a claim, and
`OpenPushSubscription` returns `ErrClaimPreferenceUnsupported`.

### Preferred states and worker pools

With `ferricstore2` `v0.2.18` or newer, claims and workers can also prefer
specific states via `PreferStates` (or `PreferStatesFunc` on `WorkerOptions`),
sharing `PreferWindowMS`. `ClaimDue`, `ClaimJobs`, `CompleteAndClaim`,
`OpenPushSubscription`, and both queue and workflow workers accept
`PreferStates`; older servers return `ErrClaimStatePreferenceUnsupported`.
Up to 16 unique non-empty states are allowed (excluding `"running"` and `"any"`),
and `max(1, len(PreferPartitions)) * max(1, len(PreferStates))` may be at most
64. When both are set, the partition decides first and the state second.

Workers that share a warm set of partitions can opt into server-managed
rendezvous partition assignment via `WorkerPool` (off by default—existing
workers send zero heartbeat commands):

```go
pooled := queue.Worker("gpu-1", func(ctx context.Context, job ferricstore.FlowRecord) error {
	return nil
}, ferricstore.WorkerOptions{
	PartitionKey: "ANY",
	WorkerPool: &ferricstore.WorkerPoolOptions{
		Pool:          "render",
		PartitionKeys: []string{"anime", "photo", "comic", "sketch"},
		TTLMS:         30_000,
	},
})
running := pooled.Start(ctx, time.Second)
_, err := running.Drain(ferricstore.DrainOptions{Timeout: 10 * time.Second})
if err != nil {
	return err
}
```

On start, the worker sends an initial `FLOW.WORKER_HEARTBEAT` (failing fast
with `ErrWorkerHeartbeatUnsupported` on older servers), generates a unique
UTF-8-safe member name when `WorkerPoolOptions.Worker` is left empty, refreshes
every `TTLMS / 3`, keeps its current partitions while the leader reports
`Settling: true`, slices assigned partitions to fit `PreferStates`, and sends
`FLOW.WORKER_LEAVE` on clean stop/drain after finishing or releasing held Flows.
Use `Client.WorkerHeartbeat`, `Client.WorkerLeave`, and `Client.ListWorkers`
directly when building custom loops.

## A loop of your own

A worker is a convenience over three calls: `ClaimDue` (or `ClaimJobs`, without
payloads), your work, and `Complete`, `Retry` or `Fail`. Write the loop yourself
when a batch of jobs is one piece of work, such as one call to a model with fifty
pictures.

`CompleteAndClaim` finishes a batch and takes the next in one request:

```go
claim := ferricstore.ClaimDueOptions{Type: "email", Worker: "mailer-1", Limit: 50}
batch, err := client.ClaimJobs(ctx, claim)
if err != nil {
	return err
}
for len(batch) > 0 {
	for _, item := range batch {
		handle(item)
	}
	next, err := client.CompleteAndClaim(ctx, ferricstore.CompleteAndClaimOptions{
		Complete: ferricstore.CompleteManyOptions{Items: batch},
		Claim:    claim,
	})
	if err != nil {
		slog.Warn("some jobs were not completed", "error", err)
	}
	batch = next.Claimed // held by this worker, also when completing failed
}
```

`ferricstore2` runs it as one fused command over native TCP. For HTTP clients,
and when an option has no compact form (a result, payload or values on
the completion; payloads or several states on the claim), the SDK sends
`CompleteMany` and then `ClaimJobs`. It decides before it sends anything, so it
never repeats a request that may have run. Set `NoFallback` to get
`ErrFlowCompleteAndClaimUnsupported` instead.

## Next

[Retries and errors](retries.md) ·
[Payloads and values](values.md) ·
[Production](production.md)
