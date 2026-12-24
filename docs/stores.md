# Key-value stores

Next to Flows, the FerricStore server keeps ordinary data that several programs share: a
cached page, a counter, a leaderboard, a lock, the last things a visitor looked at. Each kind
has a store on the client.

> Needs the FerricStore (Elixir) server; `ferricstore2` has only Flows.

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

	// Keep the profile for five minutes, so that the database is asked less.
	profile := map[string]any{"name": "Ann", "plan": "pro"}
	if err := client.KV().SetEX(ctx, "stores:profile:7", 300, profile); err != nil {
		log.Fatal(err)
	}
	cached, err := client.KV().Get(ctx, "stores:profile:7")
	if err != nil {
		log.Fatal(err)
	}
	if cached == nil {
		fmt.Println("not there, or its time is over: ask the database")
		return
	}
	fmt.Println(cached.(map[string]any)["plan"])
}
```

It prints:

```text
pro
```

## Which store

| Store | It keeps | For example |
|---|---|---|
| `KV()` | one value, or a number, for each key | a cached page, a counter |
| `Hash()` | named fields under one key | a profile whose fields change one by one |
| `ListStore()` | items in the order you put them | the last ten pages a visitor saw |
| `SetStore()` | each item once | who has voted |
| `SortedSet()` | items in the order of a score | a leaderboard |
| `Stream()` | entries that several readers follow, each at its own pace | an audit log |
| `Bitmap()` | one bit for each number | the days on which a user came |
| `Geo()` | places, found by distance | shops near a customer |
| `HyperLogLog()` | about how many different items there were | visitors of a page |
| `Bloom()` | whether an item was perhaps there | "is this address taken?" without asking the database |
| `Cuckoo()` | the same, and items can be taken out | sessions that were signed out |
| `CountMinSketch()` | about how often each item came | requests for each address |
| `TopK()` | the most frequent items | the most searched words |
| `TDigest()` | how values are spread | the time that 99 of 100 requests stay below |

The last six answer *about* right and use little memory, however many items there are.

Every store has a complete example in the
[API reference](https://pkg.go.dev/github.com/ferricstore/ferricstore-go#pkg-examples).
Redis users will know the commands behind them. FerricStore has no JSON document commands; store
JSON with a [codec](values.md#bytes-text-and-json), or a hash.

**Values.** With the default codec a store takes strings and bytes, and returns `[]byte`. Maps and
numbers need `JSONCodec`, as above. A key that is not there comes back as `nil`, without an
error.

## Fields that change one by one

```go
if _, err := client.Hash().Set(ctx, "order:1042", "status", "paid"); err != nil {
	return err
}
if _, err := client.Hash().IncrBy(ctx, "order:1042", "reminders", 1); err != nil {
	return err
}
status, err := client.Hash().Get(ctx, "order:1042", "status")
if err != nil {
	return err
}
fmt.Printf("%s\n", status)
```

## Several commands in one round trip

```go
answers, err := client.Pipeline(ctx, [][]any{
	{"SET", "order:1042:status", "paid"},
	{"INCR", "orders:paid"},
	{"LPUSH", "orders:recent", "1042"},
})
if err != nil {
	return err
}
fmt.Println(len(answers), "answers, in the order of the commands")
```

A pipeline saves time and is not a transaction: other clients can come in between.

## Several changes as one step

In a transaction the commands run together, and nobody sees the moment in between. If you do
not reach `Exec`, none of them runs. The keys must live on the same shard; the part in braces
decides that, so give them the same one:

```go
transfer, err := client.TransactionForKeys(ctx, "{bank:7}:savings", "{bank:7}:checking")
if err != nil {
	return err
}
defer transfer.Discard(ctx) // no effect after Exec
if _, err := transfer.Command(ctx, "DECRBY", "{bank:7}:savings", 200); err != nil {
	return err
}
if _, err := transfer.Command(ctx, "INCRBY", "{bank:7}:checking", 200); err != nil {
	return err
}
if _, err := transfer.Exec(ctx); err != nil {
	return err
}
```

Nothing is undone when one command fails while the others run, such as an `INCRBY` on a text:
look at the answers of `Exec`. To change one value only if it is still what you read,
`client.CAS` is enough.

## Locks, limits and shared work

A lock names its owner and ends by itself when the owner dies:

```go
_, err := client.Lock(ctx, "lock:search-index", "machine-a", 60_000)
if err != nil && strings.Contains(err.Error(), "held by another owner") {
	return nil // another machine does it
}
if err != nil {
	return err
}
defer client.Unlock(ctx, "lock:search-index", "machine-a")
```

Five attempts a minute for each address, counted over all your servers:

```go
answer, err := client.RateLimitAdd(ctx, "sign-in:203.0.113.9", 60_000, 5, 1)
if err != nil {
	return err
}
if answer.Status == "denied" {
	return fmt.Errorf("too many attempts, try again in %d ms", answer.ResetMS)
}
```

A page that takes a second to build is asked for by a hundred visitors at once. With
`FetchOrCompute` one of them builds it, and the others wait for the result. See
[its example](https://pkg.go.dev/github.com/ferricstore/ferricstore-go#Client.FetchOrCompute).

## Messages

Pub/Sub tells every program that listens. A message is not kept, so a program that is not there
misses it. For work that must be done, use a [queue](queues.md); for entries that must be read,
a stream.

```go
prices, err := client.OpenPubSub()
if err != nil {
	return err
}
defer prices.Close()
if _, err := prices.Subscribe(ctx, "prices"); err != nil {
	return err
}
if _, err := client.Publish(ctx, "prices", "lamp=129"); err != nil {
	return err
}
message, err := prices.Next(ctx)
if err != nil {
	return err
}
fmt.Printf("%s\n", message.Payload)
```

`OpenPubSub` uses the client's connection. `NewPubSub` and `NewPubSubFromURL` open one of their own,
which is better for a program that listens all the time. None of them work
[over HTTP](configuration.md#http).

## Commands without a method

`Command` sends any command as words, and `CommandForKey` also says which key decides the machine in
a cluster:

```go
answer, err := client.Command(ctx, "OBJECT", "ENCODING", "order:1042")
if err != nil {
	return err
}
fmt.Println(answer)
```

## Next

[Connections and configuration](configuration.md) ·
[examples/kv_store](../examples/kv_store/main.go)
