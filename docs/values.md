# Payloads and values

A step needs its input, and leaves something for the next one: an address, a
receipt, a scan of forty megabytes. This page says where to put each, and how large
it may be.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"strings"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

func main() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer func() { _ = client.Close() }()

	documents := ferricstore.NewWorkflowClient(client).Workflow("values-document", "read")
	documents.State("read", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		text := w.Payload().(map[string]any)["text"].(string) // the whole half megabyte
		next := ferricstore.TransitionTo("file", nil)
		next.Values = map[string]any{"words": len(strings.Fields(text))} // for a later step
		return next, nil
	})
	documents.State("file", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		document, err := w.Client.Get(ctx, w.ID(), w.PartitionKey(), []string{"words"})
		if err != nil {
			return nil, err
		}
		fmt.Println("filing a document of", document.Values["words"], "words")
		return ferricstore.CompleteWith(nil), nil
	})

	handbook := map[string]any{"text": strings.Repeat("a word ", 70_000)}
	if _, err := documents.Start(ctx, "values-handbook", handbook, ferricstore.CreateOptions{}); err != nil {
		log.Fatal(err)
	}
	worker := documents.Worker("reader-1", nil, ferricstore.WorkerOptions{})
	for step := 0; step < 2; step++ {
		if _, err := worker.RunOnce(ctx); err != nil {
			log.Fatal(err)
		}
	}
}
```

It prints:

```text
filing a document of 140000 words
```

## Which place for what

| Put it in | When | Example |
|---|---|---|
| the **payload** | it is the input of the work | the order's lines |
| a **named value** | a step makes it and a later one needs it | the receipt |
| a **value reference** | it is large, or many Flows share it | a scan, a price list |
| an **attribute** | you want to find or count Flows by it | `region`, `plan` |
| **state meta** | it says something about the state the Flow is in | who has to approve |
| the **result** | it came out at the end | the parcel's number |

One request may carry 16 MiB unless the server is set up for more, and over HTTP
1 MiB unless you [raise it](configuration.md#http). Larger data belongs in object
storage, with its address in the payload.

## Bytes, text and JSON

A payload is bytes to the server. The client's **codec** turns Go values into bytes
and back:

| Codec | You give | You get back |
|---|---|---|
| `RawCodec`, the default | strings, bytes; for Flows also maps, numbers and lists | text as `[]byte`, the others as they were |
| `JSONCodec` | whatever `encoding/json` can write | maps, lists, strings and `float64` numbers |
| `StringCodec` | text | text |

Use the same codec in the program that writes and in the one that reads:

```go
withJSON := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
defer func() { _ = withJSON.Close() }()
```

A codec of your own, for example for encryption, needs two methods, `Encode` and
`Decode`. `WithCodec` lets one goroutine at a time use it; `WithConcurrentCodec`
is for a codec that many can use at once and that gives away what it returns.

## Large payloads

You need not do anything: a worker always gets the whole payload. The server keeps
one above 64 KiB on its disk, and the client fetches it with one more request for
each batch.

Outside a worker, `GetWithPayload` does the same for one Flow. It also brings the
result, or the error, of a Flow that has ended:

```go
record, err := client.GetWithPayload(ctx, "handbook", "", nil)
if err != nil {
	return err
}
if record != nil {
	handle(record.Payload)
}
```

`Get`, `List` and queries leave them out; `PayloadRef` says where the payload is, and
`ValueMGet` reads many such references at once. It leaves out values above 64 KiB,
unless its last argument allows more. A
claim that sets `PayloadMaxBytes` keeps to that limit, and larger payloads stay out.
[examples/large_payloads](../examples/large_payloads/main.go) is a complete program.

## Named values

A named value belongs to one Flow. Set it in the change that moves the Flow, so
that both happen or neither:

```go
workflow.State("charge", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	next := ferricstore.TransitionTo("ship", nil)
	next.Values = map[string]any{"receipt": "ch_77"}
	return next, nil
})
```

or on its own, with `PutValue`:

```go
_, err := client.PutValue(ctx, "address", "12 Elm St", ferricstore.ValuePutOptions{
	OwnerFlowID: "order-1042", PartitionKey: "tenant-a",
})
if err != nil {
	return err
}
```

- **Read it** by naming it: the last argument of `Client.Get`, or `Values` of
  `ClaimDueOptions`. The claim of a workflow worker does not ask for values, so
  `WorkflowContext.Value` is `nil` there; call `w.Client.Get` as in the first
  example.
- **A name keeps its value.** Setting it to something else is refused, unless you
  say so with `OverrideValues`, or `Override` in `PutValue`. So two workers cannot
  overwrite each other without knowing.
- Named values go when the Flow goes, and take no time to live of their own.

## Shared values

One price list for a thousand Flows is stored once. `ValuePut` returns its
reference, and each Flow names it:

```go
answer, err := client.ValuePut(ctx, "lamp 129, chair 80", ferricstore.ValuePutOptions{
	PartitionKey: "shop",
	TTLMS:        ferricstore.Int64(24 * 60 * 60 * 1000),
})
if err != nil {
	return err
}
prices := fmt.Sprintf("%s", answer.(map[string]any)["ref"])
_, err = client.Create(ctx, ferricstore.CreateOptions{
	ID: "reprice:store-1", Type: "reprice", PartitionKey: "shop",
	ValueRefs: map[string]string{"prices": prices},
})
if err != nil {
	return err
}
```

Only Flows of the partition it was stored for can refer to it; for others the server
refuses it with `CROSSSLOT`. Read it with `ValueMGet`. [examples/value_refs](../examples/value_refs/main.go) is a
complete program.

## Attributes and state meta

Attributes are small facts for finding Flows: up to 16, with names up to 64 bytes
and values up to 256. A [query](queries.md) can filter by any of them.

```go
_, err := client.Create(ctx, ferricstore.CreateOptions{
	ID: "order-1042", Type: "order", State: "charge", PartitionKey: "tenant-a",
	Attributes: map[string]any{"region": "eu", "plan": "pro"},
})
if err != nil {
	return err
}
orders, err := client.List(ctx, "order", ferricstore.ReadOptions{
	PartitionKey: "tenant-a",
	Attributes:   map[string]any{"region": "eu"},
	Count:        ferricstore.Int(100),
})
if err != nil {
	return err
}
fmt.Println(len(orders), "orders from Europe")
```

State meta says something about the state the Flow is in, such as who has to approve;
it is kept for each state by itself. Neither is the place for large data or for
secrets.
