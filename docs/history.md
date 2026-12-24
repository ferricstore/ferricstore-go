# History

"What happened to order 1042?" The server writes down every change of a Flow: when it was
created, which worker claimed it, why it was tried again, how it ended. `Client.History`
reads that, for a support page, for a bug report, or to find the point to go back to.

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
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	jobs := ferricstore.NewQueueClient(client).Queue("history-import")
	_, err := jobs.Enqueue(ctx, "history-import-1", "customers.csv", ferricstore.CreateOptions{
		Idempotent: ferricstore.Bool(true),
	})
	if err != nil {
		log.Fatal(err)
	}
	worker := jobs.Worker("importer-1", func(context.Context, ferricstore.FlowRecord) error {
		return fmt.Errorf("line 7 has no e-mail address")
	}, ferricstore.WorkerOptions{ErrorPolicy: ferricstore.ErrorPolicyFail})
	if _, err := worker.RunOnce(ctx); err != nil {
		log.Fatal(err)
	}

	events, err := client.History(ctx, ferricstore.HistoryOptions{ID: "history-import-1"})
	if err != nil {
		log.Fatal(err)
	}
	for _, entry := range events {
		event := entry.([]any)
		fields := event[1].(map[string]any)
		fmt.Printf("%s %s\n", event[0], fields["event"])
	}
}
```

It prints something like:

```text
1798154218053-1 created
1798154218057-2 claimed
1798154218061-3 failed
```

Each entry is a pair: the id of the event, `<milliseconds>-<version>`, and a map of its
fields, such as `event`, `state` and `worker`. The kinds of event you will see most are
`created`, `claimed`, `transitioned`, `retry`, `signaled`, `completed`, `failed` and
`cancelled`.

## Choosing events

| Option | It keeps |
|---|---|
| `PartitionKey` | needed for a Flow that was created with one |
| `Count` | the newest so many events; `0` means 100 |
| `Rev` | the newest first |
| `Event` | one kind, such as `"failed"` |
| `Worker` | the events of one worker |
| `FromEvent`, `ToEvent` | the events between two ids, both included |
| `FromMS`, `ToMS` | the events between two times |
| `FromVersion`, `ToVersion` | the events between two versions of the Flow |
| `Values`, `PayloadMaxBytes` | payloads, results and errors as well, up to a size |

The last failures of an order, with what went wrong:

```go
tries, err := client.History(ctx, ferricstore.HistoryOptions{
	ID: "order-1042", PartitionKey: "tenant-a",
	Rev: ferricstore.Bool(true), Count: 20,
	Values: ferricstore.Bool(true), PayloadMaxBytes: ferricstore.Int64(4_096),
})
if err != nil {
	return err
}
for _, entry := range tries {
	fmt.Println(entry)
}
```

For chosen columns, or in pages with a cursor, ask with a [query](queries.md):
`FROM events WHERE run_id = @id ORDER BY event_id ASC LIMIT 100 RETURN RECORDS`.

## Going back

An event's id is a place to go back to. After the bug is mended, put the Flow there and let
it run again:

```go
events, err := client.History(ctx, ferricstore.HistoryOptions{
	ID: "order-1042", PartitionKey: "tenant-a", Event: "transitioned",
})
if err != nil || len(events) == 0 {
	return err
}
moved := fmt.Sprintf("%s", events[len(events)-1].([]any)[0])
_, err = client.Rewind(ctx, ferricstore.RewindOptions{
	ID: "order-1042", PartitionKey: "tenant-a",
	ToEvent: moved, ExpectState: "failed", // only if nobody else mended it
})
if err != nil {
	return err
}
```

`Rewind` keeps the history and adds to it. Writing down a `Reason` needs FerricStore
0.11.19 or newer.

## Trying another way

`Fork` makes copies from such a point and leaves the Flow alone: the same conversation from
the same question with two prompts, five runs of each. The copies go to a lane of their own,
which only a claim that names the group and the arm sees. Needs FerricStore 0.12.25 or newer,
or `ferricstore2`.

```go
events, err := client.History(ctx, ferricstore.HistoryOptions{ID: "chat-7", ToVersion: ferricstore.Int64(1)})
if err != nil || len(events) == 0 {
	return err
}
_, err = client.Fork(ctx, ferricstore.ForkOptions{
	ID: "chat-7", ToEvent: fmt.Sprintf("%s", events[0].([]any)[0]),
	Group: "tone", Arm: "short-answers", Count: 5,
})
if err != nil {
	return err
}

copies, err := client.ClaimDue(ctx, ferricstore.ClaimDueOptions{
	Type: "assistant", Worker: "bench-1", Limit: 5, // the type of the original
	ForkGroup: "tone", ForkArm: "short-answers",
})
if err != nil {
	return err
}
fmt.Println("trying", len(copies))

group, err := client.ForkGet(ctx, "tone") // how each arm is doing
if err != nil {
	return err
}
for name, arm := range group.Arms {
	fmt.Println(name, arm.Counts)
}
_, err = client.ForkCancel(ctx, "tone", "short answers win") // stops the rest
if err != nil {
	return err
}
```

## How long it is kept

A Flow and its history stay for 7 days after its end, and the last 100,000 events of a Flow
are kept, unless the server or the type's policy says otherwise. `RetentionTTLMS` on a create
sets it for one Flow.

`FlowHistory` is something else: a deprecated telemetry call that does not run on
`ferricstore2`. Use `History`.
