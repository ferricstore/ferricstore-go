# Quickstart

A web server should not make its visitor wait while it sends a mail or encodes a
video. It writes the work down and answers; a worker does the work, tries again
when it fails, and carries on after a crash. This page builds that in five
minutes: a server, a program that adds a job, and a worker that does it.

## 1. Start a server

Either one of the two servers runs this page
([what is the difference?](concepts.md#two-servers)).

FerricStore, with Docker, from a checkout of this repository:

```bash
docker compose up -d ferricstore
```

Or `ferricstore2`, one program without Docker:

```bash
VERSION=0.2.14 PLATFORM=darwin-arm64  # or darwin-x64, linux-x64, linux-arm64
curl -L https://github.com/ferricstore/ferricstore2/releases/download/v$VERSION/ferricstore2-v$VERSION-$PLATFORM.tar.gz | tar -xz
./ferricstore2-v$VERSION-$PLATFORM/ferricstore2 --data-dir ./flows
```

It is ready when it prints `READY port=6388`. From ferricstore2 0.2.14 on,
`npx @ferricstore/ferricstore2 --data-dir ./flows` does the same.

Both listen on `127.0.0.1:6388`.

## 2. Get the SDK

It needs Go 1.24 or newer.

```bash
go get github.com/ferricstore/ferricstore-go
```

## 3. Add a job and do it

Save this as `main.go` and start it with `go run .`:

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

	emails := ferricstore.NewQueueClient(client).Queue("quickstart-email")

	// Usually in your web server.
	_, err := emails.Enqueue(ctx, "welcome-user-7", map[string]any{
		"to":      "ann@example.com",
		"subject": "Welcome",
	}, ferricstore.CreateOptions{Idempotent: ferricstore.Bool(true)})
	if err != nil {
		log.Fatal(err)
	}

	// Usually in another program, on as many machines as you like.
	worker := emails.Worker("mailer-1", func(ctx context.Context, job ferricstore.FlowRecord) error {
		mail := job.Payload.(map[string]any)
		fmt.Printf("sending %q to %s\n", mail["subject"], mail["to"])
		return nil // done. An error brings the job back later.
	}, ferricstore.WorkerOptions{})

	result, err := worker.RunOnce(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("done:", result.Completed)
}
```

It prints:

```text
sending "Welcome" to ann@example.com
done: 1
```

Run it a second time: nothing is sent. The id `welcome-user-7` says what the work
is, and that work is done. `Idempotent` makes adding it again no error.

## 4. Keep the worker running

`RunOnce` takes what is due now and returns. A service runs until it is told to
stop:

```go
stopping, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
defer stop()

running := worker.Start(context.Background(), time.Second) // looks for work every second
<-stopping.Done()
result, err := running.Drain(ferricstore.DrainOptions{Reason: "deploy"})
if err != nil {
	return err
}
fmt.Println("completed", result.Completed)
```

`Drain` lets the running handlers finish and hands other jobs back. It needs
`ferricstore2` 0.2.11 or newer; on FerricStore use `Stop`
([Production](production.md#shutting-down)).

## What next

- What the words mean, and which feature to reach for: [Concepts](concepts.md).
- More about workers, such as how many jobs at once: [Queue workers](queues.md).
- Work of several steps, such as charge, pack, ship: [Workflows](workflows.md).
- What happens when a handler returns an error: [Retries and errors](retries.md).
