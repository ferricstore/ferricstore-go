# Troubleshooting

Find what you see, and what to do about it. If it is a message, look in
[the list of messages](#messages-of-the-server) first.

This program says most of what you need to know about one Flow and one server:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

// Usage: look <id> [partition]
func main() {
	id, partition := "troubleshooting-order-1042", ""
	if len(os.Args) > 1 {
		id = os.Args[1]
	}
	if len(os.Args) > 2 {
		partition = os.Args[2]
	}
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()

	query, parameters := "FROM runs WHERE run_id = @id RETURN RECORD", map[string]any{"id": id}
	if partition != "" {
		query = "FROM runs WHERE run_id = @id AND partition_key = @partition RETURN RECORD"
		parameters["partition"] = partition
	}
	found, err := client.FlowQuery(ctx, query, parameters)
	if err != nil {
		log.Fatal(err) // no server, a wrong password, or no permission
	}
	if len(found.Records) == 0 {
		fmt.Println("no Flow with this id and this partition")
		return
	}
	for _, field := range []string{"type", "state", "run_state", "attempts", "next_run_at_ms"} {
		value := found.Records[0][field]
		if text, ok := value.([]byte); ok {
			value = string(text)
		}
		fmt.Println(field, value)
	}
	events, err := client.History(ctx, ferricstore.HistoryOptions{ID: id, PartitionKey: partition})
	if err != nil {
		log.Fatal(err)
	}
	for _, entry := range events {
		event := entry.([]any)
		fmt.Printf("%s %s\n", event[0], event[1].(map[string]any)["event"])
	}
}
```

## The worker gets no jobs

| Look at | Because |
|---|---|
| the partition | a claim that names none takes only Flows created without one. Set `PartitionKey: "ANY"` or name it |
| the type and the state | they must be exactly those of the Flow. A queue worker takes the state `queued`, a workflow worker the states with a handler |
| `next_run_at_ms` of the Flow | it is not due yet: a `RunAtMS` in the future, or the wait after a retry |
| `state` is `running` | another worker holds it, or held it and crashed. It comes back when the lease ends |
| `MaxRunning` of the type's policy | when so many run already, a worker waits without a word. A claim of your own gets a [`GovernanceError`](governance.md#refusals): ask for fewer at a time |
| the address | another server, or another `--data-dir`, has other Flows |

## Work is done twice

- **The lease ended while somebody worked on it.** The history shows two `claimed`
  events, and the first worker counts a `Lost` Flow. Workers extend their leases, so
  their machine was asleep or cut off, or `LeaseRenewal` is false. A loop of your own
  has to [extend the lease](production.md#leases) itself.
- **The worker died after the work and before it said so.** Nothing can prevent
  this; [make the step safe to repeat](concepts.md#a-step-can-run-twice).
- **Two Flows for one thing.** Use an id made of what the work is, such as
  `receipt:order-1042`, and not a random one.

## A Flow does not move on

- It waits in a state that no worker claims. That is right when it waits for a
  [signal](signals.md); else a worker is missing, or the state's name has a typing
  mistake. [The checker](check.md) finds such names.
- It waits for [children](children.md) that have not ended.
- It is in a [FIFO state](workflows.md#in-order) behind another one of its
  partition that is being retried. The order is the point of it: mend or cancel the
  first.
- An [approval](governance.md#approvals) was granted, but nobody moved the Flow.
  Granting moves nothing by itself.

## A Flow is not there

- It has a partition, and the call does not name it.
- It ended more than 7 days ago, and its retention is over. If [S3 archiving](archive.md)
  is enabled on the type's policy, read it with `Client.ArchiveGet`.
- `Create` returned an error that nobody looked at.

`Create` without `ReturnRecord` returns `nil` and no error. That is success.

## The payload is not what was sent

- `[]byte` instead of a map: the reader has no `JSONCodec`. Everybody needs the
  same [codec](configuration.md#codecs).
- `[112 97 105 100]`: `StringCodec` was given bytes. Give it a text.
- A number is a `float64`: that is how JSON comes back. Send an id above 2^53 as a
  text.
- `nil` from `ClaimJobs`, or from [push](push.md): those leave payloads out. Use
  `ClaimDue`, or `Get`.
- An error about the size: raise `WithHTTPMaxRequestBytes` and the server's own
  limit, or store it as [chunks](values.md).

## The connection

| You see | It means | Do |
|---|---|---|
| `connection refused` | nothing listens there | start `ferricstore2`; look at the port. `ferricstore2` takes 6388, or 6389 with TLS |
| `context deadline exceeded` | the answer took longer than your context or the 30 seconds of the client | give more time, or ask for less. The command may have run |
| `NOAUTH` or `WRONGPASS` | the server wants a user, or another password | [`WithNativeCredentials`](configuration.md#the-native-connection) |
| `x509: certificate signed by unknown authority` | the certificate is from your own authority | [give it to the client](configuration.md#tls-with-your-own-authority) |
| the first command after a quiet hour fails | something in between closes quiet connections | a shorter `WithNativeHeartbeat` |
| `ErrHTTPConnectionAffineCommand` | this command needs a connection that stays open | use a `ferric://` address |
| `request_too_large`, `too_many_commands` | a limit of the HTTP client | [raise it](configuration.md#http), and the server's |

## This server cannot do that

`ERR command SET is not supported by this server` means you called a legacy
key-value command against `ferricstore2`, which is workflow-only
([The server](concepts.md#the-server)).

`ERR native unsupported opcode`, `ErrFlowPushUnsupported`,
`ErrClaimPreferenceUnsupported`, `ErrClaimStatePreferenceUnsupported`,
`ErrWorkerHeartbeatUnsupported`, `ErrFlowArchiveUnsupported`, and
`ErrFlowCompleteAndClaimUnsupported` mean the feature requires native TCP or a
newer `ferricstore2` release. See [Versions](configuration.md#versions).

## Messages of the server

A refused command changed nothing. `NativeError` and `HTTPError` hold these
messages; [Retries and errors](retries.md#errors-of-the-client) shows how to look at
them.

**About a Flow**

| Message | It means | Do |
|---|---|---|
| `ERR flow not found` | no Flow has this id in this partition | give the partition it was created with |
| `ERR flow already exists` | the id is taken | fine if it is your own second try: set `Idempotent`. Else choose another id |
| `ERR flow idempotency conflict` | the id is taken by a Flow with other content | it is other work. Choose another id |
| `ERR stale flow lease` | you do not hold it any more: the lease ended, or it was moved or cancelled | drop the work; somebody else has it |
| `ERR flow wrong state`, `ERR flow state mismatch` | it is not in the state you named | read it with `Get`: somebody moved it first |
| `ERR flow changed concurrently` | it changed while your command ran | read it, and decide again |
| `ERR flow is terminal; use FLOW.REWIND` | it has ended | leave it, or put it back with `Client.Rewind` |
| `ERR flow running state is only entered by FLOW.CLAIM_DUE` | you named `running` as the next state | name the next step |
| `ERR terminal flow state requires FLOW.COMPLETE, FLOW.FAIL, or FLOW.CANCEL` | you named `completed`, `failed` or `cancelled` as the next state | use `Complete`, `Fail` or `Cancel` |
| `ERR flow max_active_ms exceeded` | it lived longer than its `MaxActiveMS` allows | it ends as `failed`. Allow more |
| `ERR flow parent is terminal` | the parent has ended and takes no more children | |
| `ERR flow child group idempotency conflict` | the group was used with other children | name another group |

**About order and policies**

| Message | It means | Do |
|---|---|---|
| `ERR flow partition_key is required for fifo state` | a FIFO state keeps the order within a partition | give the Flow a `PartitionKey` |
| `ERR flow priority is not supported for fifo state` | the order is the order | leave `Priority` out |
| `ERR stale flow policy generation` | somebody changed the policy since you read it | read it again with `PolicyGet` |

**About the server**

| Message or code | It means | Do |
|---|---|---|
| `NOPERM` | your user may not run this command, or not on this partition | ask who runs the server |
| `busy`, `BUSY flow shards are overloaded, retry later` | too much is waiting, or memory or disk is nearly full. Nothing ran | the client waits and tries once more. If it goes on: more workers, or more room |
| `reroute` | this machine does not lead the shard. Nothing ran | connect with [`NewTopologyClientFromURLs`](configuration.md#a-cluster) |
| `ferricstore native request body exceeds 16777216-byte encoding limit` | one request is larger than 16 MiB. Nothing was sent | smaller batches, or keep the data [somewhere else](values.md#which-place-for-what) |
| `ERR flow batch item count exceeds maximum`, `ERR flow limit exceeds maximum` | `ferricstore2` takes up to 100,000 Flows in a batch and 10,000 in a claim | split it |
| `ERR reply exceeds the response limit` | the answer is larger than 64 MiB | ask for fewer at a time |
| `ERR too many blocked FLOW.CLAIM_DUE requests are waiting` | too many workers wait with `BlockMS` | fewer claims with a larger `Limit` |
| `GOVERNANCE_...` | a budget, a limit, an approval or an effect says no | [Budgets and limits](governance.md) |

A refused query has messages of its own, with a hint:
[When a query is refused](queries.md#when-a-query-is-refused).
