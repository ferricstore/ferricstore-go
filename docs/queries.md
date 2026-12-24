# Queries

A page that lists the failed orders of a customer. A number for a dashboard: how many
jobs wait? A script that looks at everything of last night. `Client.FlowQuery` asks
such questions in FQL1, a small language that looks like SQL. To read one Flow whose id
you know, `Client.Get` is enough; to read what happened to it, see
[History](history.md).

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

func main() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	for _, id := range []string{"queries-order-1", "queries-order-2"} {
		_, err := client.Create(ctx, ferricstore.CreateOptions{
			ID: id, Type: "queries-order", State: "charge", PartitionKey: "queries-tenant",
			Attributes: map[string]any{"region": "eu"}, Idempotent: ferricstore.Bool(true),
		})
		if err != nil {
			log.Fatal(err)
		}
	}

	const query = `
		FROM runs
		WHERE partition_key = @tenant AND type = @type AND state = @state
		ORDER BY updated_at_ms DESC LIMIT 25
		RETURN RECORDS (run_id, state, attribute.region)`
	parameters := map[string]any{"tenant": "queries-tenant", "type": "queries-order", "state": "charge"}

	answer, err := client.FlowQuery(ctx, query, parameters)
	for err == nil && len(answer.Records) < 2 { // the index of FerricStore is a moment behind
		time.Sleep(100 * time.Millisecond)
		answer, err = client.FlowQuery(ctx, query, parameters)
	}
	var refused *ferricstore.FlowQueryError
	if errors.As(err, &refused) {
		log.Fatal("the query is not right: ", refused) // says where, and what to write
	}
	if err != nil {
		log.Fatal(err)
	}
	for _, order := range answer.Records {
		fmt.Printf("%s waits for %s\n", order["id"], order["state"])
	}
}
```

It prints:

```text
queries-order-2 waits for charge
queries-order-1 waits for charge
```

Three rules save most of the errors:

- **Name one partition.** A page and a count need exactly one `partition_key =`.
  There is no query over all partitions.
- **Give values as parameters**, `@name`. A value from a user can then never change
  the query. The names in the map have no `@`.
- **`run_id` comes back as `id`** in the records, and texts come back as `[]byte`.

On FerricStore an index answers, and may miss a write of the last moment.
`ferricstore2` reads the records themselves. `answer.Quality` says which it was.

## The four kinds

| To read | Write | It needs |
|---|---|---|
| one Flow | `FROM runs WHERE ... RETURN RECORD` | `run_id =`, and `partition_key =` if it was created with one |
| a page of Flows | `FROM runs WHERE ... ORDER BY ... LIMIT n RETURN RECORDS` | one `partition_key =` |
| how many | `FROM runs WHERE ... RETURN COUNT` | one `partition_key =` |
| the events of one Flow | `FROM events WHERE ... ORDER BY event_id ... LIMIT n RETURN RECORDS` | `run_id =`, and `partition_key =` if it was created with one |

One Flow:

```go
found, err := client.FlowQuery(ctx,
	"FROM runs WHERE run_id = @id AND partition_key = @tenant RETURN RECORD",
	map[string]any{"id": "order-1042", "tenant": "tenant-a"})
if err != nil {
	return err
}
if len(found.Records) == 1 {
	fmt.Printf("%s\n", found.Records[0]["state"])
}
```

A count:

```go
failed, err := client.FlowQuery(ctx,
	"FROM runs WHERE partition_key = @tenant AND type = 'order' AND state IN ('failed', 'needs_help') RETURN COUNT",
	map[string]any{"tenant": "tenant-a"})
if err != nil {
	return err
}
if failed.Count != nil {
	fmt.Println("orders to look at:", *failed.Count)
}
```

By attribute, or by what was noted about a state. A name with a dot or a space goes in
brackets:

```go
page, err := client.FlowQuery(ctx, `
	FROM runs
	WHERE partition_key = @tenant AND type = 'order'
	  AND attribute.region = 'eu' AND attribute['customer.id'] = @customer
	ORDER BY priority DESC, created_at_ms ASC LIMIT 50
	RETURN RECORDS`,
	map[string]any{"tenant": "tenant-a", "customer": "c-77"})
if err != nil {
	return err
}
fmt.Println(len(page.Records), "orders")
```

## Pages

`LIMIT` is at most 100. When more follow, send the same query again with
`CURSOR @cursor` before `RETURN`:

```go
const (
	firstPage = `FROM runs WHERE partition_key = @tenant AND type = 'order'
		ORDER BY created_at_ms ASC LIMIT 100 RETURN RECORDS (run_id, state)`
	nextPage = `FROM runs WHERE partition_key = @tenant AND type = 'order'
		ORDER BY created_at_ms ASC LIMIT 100 CURSOR @cursor RETURN RECORDS (run_id, state)`
)
query, parameters := firstPage, map[string]any{"tenant": "tenant-a"}
for {
	page, err := client.FlowQuery(ctx, query, parameters)
	if err != nil {
		return err
	}
	for _, order := range page.Records {
		fmt.Printf("%s %s\n", order["id"], order["state"])
	}
	if page.Page == nil || !page.Page.HasMore {
		break
	}
	query, parameters["cursor"] = nextPage, page.Page.Cursor
}
```

A cursor belongs to its query, lasts five minutes, and does not outlive a restart of
the server: begin again at the first page then. Pages read live records, so a Flow that
changes in the meantime can appear twice or not at all.

## The language

**Fields.** `partition_key`, `run_id`, `type`, `state`, `run_state`,
`parent_flow_id`, `root_flow_id`, `correlation_id`; the times `created_at_ms`,
`updated_at_ms`, `next_run_at_ms`, `lease_deadline_ms`; the numbers `priority`,
`attempts`, `version`, `max_active_ms`; `attribute.<name>`; and
`state_meta.<state>.<name>`.

**Conditions**, joined with `AND` only:

| Write | It means |
|---|---|
| `field = value` | equal |
| `field IN (a, b)` | one of up to 20 values |
| `field BETWEEN a AND b` | from `a` to `b`, both included |
| `field FROM a TO b` | from `a` up to `b`, without `b`; only for the four times |
| `field IS NULL` | a built-in field that is not set |
| `attribute.region IS MISSING` | an attribute that was never given |

There is no `OR`, `NOT`, `<`, `>`, `LIKE` or join.

**Order.** `ORDER BY` takes one or two of `updated_at_ms`, `created_at_ms`,
`next_run_at_ms`, `lease_deadline_ms`, `version`, `priority`, `attempts` and
`max_active_ms`, each with `ASC` or `DESC`. Events are ordered by `event_id` alone.

**Columns.** After `RETURN RECORD` or `RETURN RECORDS` you may list up to 32 fields in
parentheses, which saves network and decoding. It does not change what the server has to
read. Payloads are never in the answer: read those with `Client.Get`.

When the names of the columns come from your program, let the SDK write the clause, with
the quotes in the right places:

```go
customer, err := ferricstore.FlowAttributeProjection("customer.id")
if err != nil {
	return err
}
query, err := ferricstore.ProjectFlowQuery(
	"FROM runs WHERE run_id = @id", ferricstore.FlowProjectionRecord,
	ferricstore.FlowRunID, ferricstore.FlowRunState, customer)
if err != nil {
	return err
}
fmt.Println(query)
```

## When a query is refused

The error is a `*FlowQueryError`. Its `Code` is for your program; its `Error()` text says
what is wrong, where, and what to write instead. The usual ones:

| You wrote | Write |
|---|---|
| `SELECT * FROM runs` | `FROM runs WHERE ... RETURN RECORDS` |
| no `partition_key` | `partition_key = @tenant`, exactly once |
| `attr.region` | `attribute.region` |
| `WHERE id = @id` | `WHERE run_id = @id` |
| `ORDER BY updated_at_ms` | `ORDER BY updated_at_ms DESC`: the direction is required |
| `ORDER BY run_at_ms ASC` | `ORDER BY next_run_at_ms ASC` |
| `LIMIT @n` | the number itself, 1 to 100 |
| `CURSOR 'fqc1_...'` | `CURSOR @cursor` |
| `state = "failed"` | single quotes, or a parameter |
| `updated_at_ms > 1000` | `updated_at_ms BETWEEN 1001 AND @now` |

Two mistakes answer nothing instead of an error: a Flow that was created with a partition
is looked for by its `run_id` alone; or an attribute was stored as the text `"5"` and is
compared with the number `5`.

## What a query costs

`partition_key`, `type` and `state` choose what is read, and so does a range of
`updated_at_ms`. Every other condition is checked on each Flow that was read. So put a
type and a state beside an attribute, or the server reads the whole partition.

`FlowExplain` shows the plan and reads nothing. `FlowExplainAnalyze` runs the query, and
returns what it cost without the records:

```go
cost, err := client.FlowExplainAnalyze(ctx,
	"FROM runs WHERE partition_key = @tenant AND attribute.region = 'eu' RETURN COUNT",
	map[string]any{"tenant": "tenant-a"})
if err != nil {
	return err
}
if cost.Actual != nil {
	fmt.Println("looked at", cost.Actual.ScannedEntries, "Flows")
}
```

`FlowQueryIndexes` is for administrators of a FerricStore server: which indexes there are,
and whether one is still being built after an upgrade.

## Short forms

For the usual lists there are methods that write the query for you: `List`, `Search`,
`Terminals`, `Failures`, `Stuck`, `ByParent`, `ByRoot` and `ByCorrelation`, and
`CountByState` for a number. The lists need a `PartitionKey`. The old options `IncludeCold`
and `ConsistentProjection` are refused, because the queries behind these methods have no
such thing.

```go
stuck, err := client.Stuck(ctx, "order", "tenant-a", ferricstore.Int(20), nil, nil)
if err != nil {
	return err
}
for _, order := range stuck {
	fmt.Println(order.ID, "was held by a worker that went away")
}
```

`TelemetryFlowQuery` is something else, deprecated, and does not run on `ferricstore2`.
