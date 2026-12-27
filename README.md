# FerricStore Go SDK

Background work that survives crashes, for Go programs. Your program says what
has to be done: send this mail, encode this video, charge and then ship this
order. FerricStore writes it down and hands it to a worker. If the worker fails or
dies, another one gets the work again, and a workflow goes on at the step it had
reached.

Your code runs in your own process. The server keeps the state: who works on what,
until when, what failed and when to try again, and the whole history of it.

[Guides](docs/README.md) ·
[API reference](https://pkg.go.dev/github.com/ferricstore/ferricstore-go) ·
[Changelog](CHANGELOG.md)

## A worker in one minute

Start a server, on `127.0.0.1:6388`:

```bash
docker compose up -d ferricstore  # from a checkout of this repository
```

Or, without Docker, `ferricstore2`, which has Flows but no key-value side:

```bash
VERSION=0.2.15 PLATFORM=darwin-arm64  # or darwin-x64, linux-x64, linux-arm64
curl -L https://github.com/ferricstore/ferricstore2/releases/download/v$VERSION/ferricstore2-v$VERSION-$PLATFORM.tar.gz | tar -xz
./ferricstore2-v$VERSION-$PLATFORM/ferricstore2 --data-dir ./flows
```

Get the SDK, with Go 1.24 or newer:

```bash
go get github.com/ferricstore/ferricstore-go
```

Add a job and do it:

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
	emails := ferricstore.NewQueueClient(client).Queue("readme-email")

	// In your web server: write the work down, and answer at once. The id says
	// what the work is, so the same mail is not sent twice.
	_, err := emails.Enqueue(ctx, "receipt:order-1042", map[string]any{"to": "ann@example.com"},
		ferricstore.CreateOptions{Idempotent: ferricstore.Bool(true)})
	if err != nil {
		log.Fatal(err)
	}

	// In a worker, on as many machines as you like.
	worker := emails.Worker("mailer-1", func(ctx context.Context, job ferricstore.FlowRecord) error {
		mail := job.Payload.(map[string]any)
		fmt.Println("sending a receipt to", mail["to"])
		return nil // done. With an error the job comes back later
	}, ferricstore.WorkerOptions{Concurrency: 16})
	if _, err := worker.RunOnce(ctx); err != nil { // a service calls Start or RunForever
		log.Fatal(err)
	}
}
```

It prints:

```text
sending a receipt to ann@example.com
```

The [quickstart](docs/quickstart.md) explains each line, and turns this into a
service.

## What it can do

| You want | Guide |
|---|---|
| to send mails, encode videos, call slow services in the background | [Queue workers](docs/queues.md) |
| a process of several steps, such as charge, pack, ship | [Workflows and states](docs/workflows.md) |
| to find mistakes in a workflow before it runs | [Check a workflow](docs/check.md) |
| to choose what is tried again, and how often | [Retries and errors](docs/retries.md) |
| to hand data to a worker, small or many megabytes | [Payloads and values](docs/values.md) |
| to split work into parts and join them again | [Children and fan-out](docs/children.md) |
| to wait for a payment, a person or a webhook | [Signals](docs/signals.md) |
| to start work every night, or next Tuesday | [Schedules](docs/schedules.md) |
| to stay within a budget, protect a slow service, ask a person first | [Budgets, limits, circuits, approvals and effects](docs/governance.md) |
| jobs the moment they are due | [Push subscriptions](docs/push.md) |
| to list and count Flows, or see what happened to one | [Queries](docs/queries.md), [History](docs/history.md) |
| a cache, a counter, a leaderboard, a lock, messages | [Key-value stores](docs/stores.md) |
| TLS, passwords, HTTP, a cluster | [Connections and configuration](docs/configuration.md) |
| no server at all, for a desktop program | [An embedded node](docs/embedded.md) |
| to run it for real | [Production](docs/production.md), [Troubleshooting](docs/troubleshooting.md) |

New to it? Read [Concepts](docs/concepts.md) first: it explains Flow, state,
partition and lease in ten minutes.

## Which server

The SDK talks to two servers. **FerricStore** has Flows and key-value stores.
**ferricstore2** has only Flows; it is one small binary, can hand work back when a
worker shuts down, can push jobs, and can run as a child process of your program.
Code that uses Flows runs on both.

Go SDK 0.22.0 requires FerricStore 0.11.4 or newer, or any `ferricstore2`. Some
features need a newer one: see [Versions](docs/configuration.md#versions).

## Examples

Whole programs to read and to run, against a server on `127.0.0.1:6388`:

- [durable_queue](examples/durable_queue/main.go): a queue and its worker
- [state_workflow](examples/state_workflow/main.go): an order of several steps
- [fanout](examples/fanout/main.go): children, and a parent that waits for them
- [signals](examples/signals/main.go): a workflow that waits for the outside
- [value_refs](examples/value_refs/main.go): values that several Flows share
- [large_payloads](examples/large_payloads/main.go): many megabytes
- [kv_store](examples/kv_store/main.go): the key-value side

The [API reference](https://pkg.go.dev/github.com/ferricstore/ferricstore-go#pkg-examples)
has a short example for every function and every set of options.

## Working on the SDK

[Developing](docs/development.md) has the toolchain, the checks and the integration
tests; [Contributing](CONTRIBUTING.md) the rules for a change.
