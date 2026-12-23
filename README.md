# FerricStore Go SDK

Go SDK for FerricStore and FerricFlow.

FerricStore exposes a native binary command protocol. FerricFlow adds durable workflow state, leases, retries, history, value refs, and repair data while your Go service keeps running the application code.

## Install

```bash
go get github.com/ferricstore/ferricstore-go
```

```go
import ferricstore "github.com/ferricstore/ferricstore-go"
```

## Local Server

```bash
docker compose up -d ferricstore
```

The compose file uses the SDK's pinned tested FerricStore 0.12.19 image by default and exposes the native protocol on `127.0.0.1:6388`.
Set `FERRICSTORE_IMAGE=quay.io/ferricstore/ferricstore:<version>` when you want to pin a specific server image.

## Compatibility

Go SDK 0.18.0 requires FerricStore 0.11.4 or newer for native TCP. The HTTP
transport requires the stateless gateway shipped by FerricStore OSS 0.11.11 or
newer. With FerricStore 0.11.24 or newer the native transport
negotiates compact Stream mode 34 for homogeneous auto-ID `XADD` batches,
compact Pub/Sub mode 35 for homogeneous `PUBLISH` batches, and ordered
`pubsub_batch_v1` receive expansion. The native wire protocol and generic
compatibility path remain v1.

Rewind reason persistence requires FerricStore OSS 0.11.19 or newer; the SDK's
general compatibility floor remains 0.11.4.

## Client

```go
ctx := context.Background()
client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
defer func() { _ = client.Close() }()
```

`WithCodec` serializes custom codec calls and snapshots mutable results so one
client is safe to share across goroutines. Use `WithConcurrentCodec` only for a
custom codec that supports overlapping calls and transfers ownership of every
mutable value it returns.

Use `NewClientFromURL` when you prefer URL configuration:

```go
client, err := ferricstore.NewClientFromURL("ferric://127.0.0.1:6388")
```

Use `ferrics://` for TLS when credentials leave a trusted local network:

```go
client, err := ferricstore.NewClientFromURL(
	"ferrics://ferricstore.example.com:6389",
	ferricstore.WithNativeOptions(
		ferricstore.WithNativeCredentials("default", password),
	),
)
```

Use an `http://` or `https://` URL to send the same commands through a
FerricStore HTTP server. HTTP/1.1 uses persistent keep-alive connections and
HTTPS negotiates HTTP/2 by default when the server offers it:

```go
client, err := ferricstore.NewClientFromURL(
	"https://ferricstore-http.example.com",
	ferricstore.WithHTTPOptions(
		ferricstore.WithHTTPBasicAuth("default", password),
		ferricstore.WithHTTP2(true),
	),
)
```

Bearer authentication is available through `WithHTTPBearerToken`. Basic
username/password authentication is accepted only with `https://`; an empty
username means `default`. A `Pipeline` is encoded as one ordered HTTP request,
including per-command errors. Request, response, batch, connection, and whole
request deadline limits are configurable with `WithHTTP*` options.

The HTTP endpoint is stateless. Commands that need one persistent connection
(`AUTH`, `CLIENT`, transactions, Pub/Sub/event subscriptions, `WATCH`, monitor
or replication streams, and native negotiation/routing controls) return
`ErrHTTPConnectionAffineCommand` before network I/O; use `ferric://` or
`ferrics://` for those commands. Blocking list/stream reads remain supported as
one long-lived HTTP request; their server wait extends (or, for an indefinite
wait, disables) the SDK's default timeout while the caller context stays
authoritative. `CommandExec` and its optional request context
are carried in a structured envelope rather than exposed as a user command.
SDK-owned HTTP clients follow redirects with a hardened policy: credential,
referrer, and caller/SDK-specific headers are retained only within the exact
same origin, defined by normalized scheme, hostname/IP, and effective port.
IPv6 zones must match exactly. Cross-origin redirects, including HTTP-to-HTTPS
upgrades and port changes, clear copied headers; unsafe body-preserving 307/308
redirects are rejected, and redirect URLs with userinfo are rejected. POST to
GET redirects do not restore body headers. Unicode/punycode IDNA aliases are
not normalized and fail closed, so credentials may be dropped rather than risk
treating different authorities as the same. Redirect error causes expose only a
safe redirect diagnostic and optionally the redirected scheme and host, or a
constant diagnostic when those are unavailable; path, raw path, query,
fragment, userinfo, and opaque URL data are not exposed. A client supplied with
`WithHTTPClient` is caller-owned; its
`CheckRedirect`, `Jar`, and body redirect behavior are honored as supplied.
If a caller redirect callback error embeds the target URL in nested text, the
SDK exposes a formatting-safe sanitized wrapper that intentionally does not
unwrap the raw redirect error through `errors.Is`/`errors.As`.

Avoid putting production passwords in URLs because URLs are commonly copied into logs, shell history, and process metadata.

To run the complete HTTP-compatible integration surface against a real TLS
listener with ACL authentication, use:

```bash
FERRICSTORE_IMAGE=quay.io/ferricstore/ferricstore:0.12.19@sha256:91364b8a9f1e20fc530154068c9a0dedbf11b2d134b92692b258feeb784eff7d \
  ./scripts/integration-http-tls.sh
```

The runner creates a private test CA, verifies that unauthenticated access and
a restricted user's forbidden `SET` are rejected, and configures
`FERRICSTORE_USERNAME`, `FERRICSTORE_PASSWORD`, and `FERRICSTORE_CA_FILE` for
the SDK. Connection-affine transaction, subscription, and reconnect scenarios
remain in the native integration suite.

### Platform credential broker

Managed Platform users and services authenticate to the control plane with a
time-limited `fsp_user_` token or an `fsp_sa_` service-account token. Exchange
it for a short-lived, namespace-scoped Enterprise credential and construct the
native client in one call:

```go
broker, err := ferricstore.NewPlatformCredentialBroker(
	"https://platform.example.com",
	nil,
)
if err != nil {
	return err
}

client, credential, err := broker.NewClient(ctx, platformToken,
	ferricstore.PlatformCredentialRequest{
		Organization: "acme",
		ClusterID:    "018f20dc-7c39-7f16-9fa8-7e807f9a0f48",
		TTL:          15 * time.Minute,
	},
)
if err != nil {
	return err
}
defer func() { _ = client.Close() }()

_ = credential.ExpiresAt // refresh and replace the client before this deadline
```

The broker requires HTTPS except on loopback, rejects redirects and
credential-bearing URLs, bounds response size, and never forwards the Platform
token to FerricStore. Native credentials expire after 1 minute–1 hour and are
authoritatively rejected by the packaged Enterprise data plane, including on
an already-authenticated connection.

Default client behavior matches the Python SDK:

- one native protocol connection per `Client`
- 30s request timeout
- 30s TCP keepalive and idle protocol heartbeat
- one safe reconnect retry for closed-connection failures before a command reaches the server
- no hidden auto-batching; use `Pipeline` or high-level worker APIs when you want batching
- queue/workflow workers default to batch size 10, concurrency 1, and a 30s claim lease

This is the recommended starting point for application code:

```go
client := ferricstore.NewClient("127.0.0.1:6388")
defer func() { _ = client.Close() }()
```

Use `Command` for low-level connection-mode commands or any command that does not need a polished helper:

```go
value, err := client.Command(ctx, "PING")
```

Use `NewAutoBatchClient` when many goroutines issue independent commands and you want the SDK to coalesce them into native protocol pipeline flushes:

```go
client := ferricstore.NewAutoBatchClient("127.0.0.1:6388", ferricstore.AutoBatchOptions{
	MaxSize:       100,
	FlushInterval: time.Millisecond,
}, ferricstore.WithCodec(ferricstore.JSONCodec{}))
defer func() { _ = client.Close() }()
```

Autobatching is opt-in because it can add up to `FlushInterval` latency to a single lonely request. For latency-first services, use `NewClient`; for high-throughput producers, use `NewAutoBatchClient`, `Pipeline`, or FerricFlow batch APIs.

If a request context is canceled before an autobatch flush starts, the SDK skips that command. Once a command has been flushed to FerricStore, cancellation only stops the caller from waiting; the server may still commit the command.

Manual buffering is bounded by default to 4,096 commands and 16 MiB of
retained command data. Use `NewBufferedExecutorWithOptions` to choose smaller
application-specific limits; admission returns `ErrBufferedCapacity` instead
of growing the process heap without bound.

## Durable Queue

```go
queue := ferricstore.NewQueueClient(client).Queue("email")

_, err := queue.Enqueue(ctx, "email-1", map[string]any{"to": "user@example.com"}, ferricstore.CreateOptions{
	PartitionKey: "tenant:1",
})

worker := queue.Worker("worker-1", func(ctx context.Context, job ferricstore.FlowRecord) error {
	// Send the email here.
	return nil
}, ferricstore.WorkerOptions{
	BatchSize:   50,
	Concurrency: 16,
})

_, err = worker.RunOnce(ctx)
```

The worker claims due jobs, runs handlers concurrently, then completes, retries, fails, or returns handler errors based on `ErrorPolicy`.

For a long-running process, start the worker and stop it with context cancellation:

```go
ctx, cancel := context.WithCancel(context.Background())
handle := worker.Start(ctx, time.Second)

// Later, during shutdown:
cancel()
stats, err := handle.Join()
```

Use `ErrorPolicyRetry` for transient errors, `ErrorPolicyFail` for permanent business failures, and `ErrorPolicyReturn` when your app wants to handle the error and leave the job lease semantics explicit.

### Preferring partitions

A worker that is quicker with some work than with other, such as a GPU worker
with a model loaded, can take that work first (ferricstore2 0.2.12 or newer):

```go
worker := queue.Worker("worker-1", handler, ferricstore.WorkerOptions{
	PartitionKey:         "ANY",
	PreferPartitionsFunc: func() []string { return loadedModels() }, // "model:llama", ...
	PreferWindowMS:       60_000,
})
```

`PreferPartitions` is a list, best first. `PreferPartitionsFunc` returns one and
is called before each claim. A claim that is already waiting on the server keeps
the list it was sent with.

- When the preferred partitions have no due Flow, the claim takes the oldest of
  the others.
- A preference orders Flows of one priority; a higher priority still goes first.
- No Flow is passed over for one that fell due `PreferWindowMS` or more after
  it. The server's default is 60,000.
- A claim prefers at most 16 partitions, and only ones it takes from: use
  `PartitionKey: "ANY"` or list them in `PartitionKeys`. The server refuses
  others. An empty list prefers nothing.

Queue and workflow workers take all three options. `ClaimDueOptions` (so also
`CompleteAndClaim` and `OpenPushSubscription`) and `ReclaimOptions` take
`PreferPartitions` and `PreferWindowMS`. Older servers refuse a claim that
prefers, and `OpenPushSubscription` returns `ErrClaimPreferenceUnsupported`.

### Complete and claim in one round trip

A worker loop that claims jobs without payloads can complete its finished
jobs and claim the next batch in one request:

```go
claim := ferricstore.ClaimDueOptions{Type: "email", Worker: "worker-1", PartitionKey: "tenant:1", Limit: 50}
jobs, err := client.ClaimJobs(ctx, claim)
for err == nil && len(jobs) > 0 {
	// Handle jobs here.
	result, err := client.CompleteAndClaim(ctx, ferricstore.CompleteAndClaimOptions{
		Complete: ferricstore.CompleteManyOptions{Items: jobs},
		Claim:    claim,
	})
	if err != nil {
		log.Print(err) // result.Claimed still holds the jobs leased to this worker
	}
	jobs = result.Claimed
}
```

ferricstore2 0.2.2 or newer runs it as one `FLOW.COMPLETE_AND_CLAIM`. Other
servers, HTTP clients, and options the compact form cannot carry (a result,
payload, values or state metadata on the completion; payloads or several
states on the claim) get `CompleteMany`, then `ClaimJobs`. The SDK picks the
path before it sends anything, so it never resends a request the server may
have run. Set `NoFallback` to get `ErrFlowCompleteAndClaimUnsupported`
instead.

### Push delivery

On ferricstore2 0.2.2 or newer, a worker can subscribe and let the server push
leased jobs as credits allow, instead of polling:

```go
sub, err := client.OpenPushSubscription(ctx, ferricstore.PushSubscriptionOptions{
	Claim:          ferricstore.ClaimDueOptions{Type: "email", Worker: "worker-1", PartitionKey: "tenant:1"},
	InitialCredits: 100,
	MaxBatch:       50,
})
defer sub.Close(context.Background())
for {
	jobs, err := sub.Next(ctx)
	if err != nil {
		break // ErrFlowPushConnectionLost: open a new subscription
	}
	// Handle and complete jobs here, then let the server send as many more.
	if err := sub.GrantCredits(ctx, len(jobs)); err != nil {
		break
	}
}
```

Pushed jobs carry no payload, like `ClaimJobs`. A subscription lives on one
connection; when the connection closes, `Next` returns the batches already
received, then `ErrFlowPushConnectionLost`. When the server ends it (for
example after a leader change), `Next` returns the server's `NativeError`.
Servers without push return `ErrFlowPushUnsupported`.

## Large Payloads

Payloads up to the request limit work like small ones. Reads return a payload
inline up to 64 KiB and the server keeps larger ones on disk; a claim fetches
those by reference in one extra request per batch, so queue workers and
workflow handlers always get the whole payload:

```go
docs := ferricstore.NewQueueClient(client).Queue("index-documents")

// About 500 KB of text.
_, err := docs.Enqueue(ctx, "doc-1", map[string]any{"name": "handbook.txt", "body": handbookText}, ferricstore.CreateOptions{})

worker := docs.Worker("indexer-1", func(ctx context.Context, job ferricstore.FlowRecord) error {
	doc := job.Payload.(map[string]any) // the whole document
	fmt.Println(len(strings.Fields(doc["body"].(string))))
	return nil
}, ferricstore.WorkerOptions{BatchSize: 10})
```

Outside a worker, a read names a large payload's reference in `PayloadRef`
(with `PayloadSize` and `PayloadOmitted` when the read asked for the payload),
and `ValueMGet` reads it:

```go
record, err := client.Get(ctx, "doc-1", "", nil)
if record.Payload == nil && record.PayloadRef != "" {
	values, err := client.ValueMGet(ctx, []string{record.PayloadRef}, ferricstore.Int64(16<<20))
}
```

A claim that sets `PayloadMaxBytes` keeps its limit, and larger payloads stay
omitted. Keep data beyond the request limit in object storage and pass a
reference. [examples/large_payloads](examples/large_payloads/main.go) is the
complete program: a queue, a two-state workflow and a read by reference.

## State Workflow

FerricFlow models workflows as explicit states and transitions.

```go
workflow := ferricstore.NewWorkflowClient(client).Workflow("order", "validate")

workflow.State("validate", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	return ferricstore.TransitionTo("charge", map[string]any{"validated": true}), nil
})

workflow.State("charge", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	return ferricstore.CompleteWith(map[string]any{"status": "paid"}), nil
})

_, err := workflow.Start(ctx, "order-1", map[string]any{"amount": 42}, ferricstore.CreateOptions{
	PartitionKey: "tenant:1",
})

_, err = workflow.Worker("orders-1", nil, ferricstore.WorkerOptions{
	BatchSize:   25,
	Concurrency: 8,
}).RunOnce(ctx)
```

The state machine data is stored in FerricStore. The SDK does not add another database or persistence layer.

### Durable workflow steps

Use `Advance` when the only durable operation is a state change. It reads the
workflow identity, partition, current run state, lease token, and fencing token
from the claimed item and returns the renewed claim:

```go
job, err = client.Advance(ctx, job, "schedule_warning")
```

Use `Step` for an operation whose result must be journaled with the transition:

```go
job, result, err := client.Step(
	ctx,
	job,
	"charge-customer:v1",
	func() (any, error) {
		return stripe.Charge(150, job.ID+":charge-customer:v1")
	},
	"schedule_warning",
)
```

The step name is a stable replay identity and must not change between retries.
If its result is already committed, FerricStore returns the stored result and
the closure does not run again. External providers still need a stable
idempotency key because the process can stop after the external effect but
before the result reaches FerricStore.

Inside a workflow handler, `WorkflowContext.Advance` and
`WorkflowContext.Step` adopt the refreshed lease automatically. Return the
new step's `AppliedOutcome`, or use `OutcomeOr` to make the replay branch
explicit. A waiting workflow does not occupy a worker: return a waiting
transition so FerricStore persists the state and releases the claim. After a
timer, signal, or approval makes it runnable, any available worker can claim a
fresh lease and continue. If no worker is running, the workflow remains durable
until one becomes available.

`StepContinue` remains available only as a deprecated low-level migration API.
Use `Advance` for a state-only change and `Step` for a journaled closure.

`Advance` and the commit half of `Step` sample `NOW` from the client process wall clock.
FerricStore evaluates the supplied `NOW` when it renews the lease;
server time is not returned or silently substituted by the SDK. Keep worker
hosts time-synchronized, and use explicit `NowMS` options only for controlled
tests or deliberate application scheduling. Request deadlines are client-side
wait limits and do not prove that a dispatched mutation failed. The SDK marks
such an outcome unknown so a worker recovers by reading or reclaiming instead
of applying a stale fallback mutation.

These APIs use the same command and recovery semantics over native TCP,
HTTP/1.1, and HTTP/2.

For service workers, use the same lifecycle helper:

```go
worker := workflow.Worker("orders-1", nil, ferricstore.WorkerOptions{
	BatchSize:   25,
	Concurrency: 8,
})
handle := worker.Start(ctx, time.Second)
defer handle.Stop()
```

### Shutting down

`Stop` cancels running handlers, and their Flows wait for their leases to run
out. With ferricstore2 0.2.11 or newer, `Drain` hands them back instead, with
no attempt spent:

```go
signals, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
defer stop()

// Not the signal's context: a drain needs handlers to keep running.
handle := worker.Start(context.Background(), time.Second)
<-signals.Done()
result, err := handle.Drain(ferricstore.DrainOptions{Timeout: 25 * time.Second, Reason: "deploy"})
```

No more Flows are claimed. Claimed Flows whose handler has not started are
released at once, and running handlers may finish. When the time is up, their
contexts are canceled and those Flows are released too; what such a handler
still returns is ignored.

A handler that cannot do its Flow now can hand it back itself with
`return ferricstore.ReleaseWith("wrong model")`; set `RunAtMS` on the result to
delay the next claim. The policy's `MaxReleases` (100 unless set) limits how
often: a release past it counts as a retry.

FIFO Flow state policy is opt-in per state:

```go
workflow.State("validate", validateHandler)
workflow.State("charge", chargeHandler, ferricstore.FlowStatePolicy{
	Mode: ferricstore.FlowStateModeFIFO,
})

_, err := workflow.InstallPolicy(ctx, ferricstore.PolicyOptions{})
```

FIFO states require `PartitionKey`; priority is for parallel states.

Direct policy updates deep-patch the stored snapshot. Workflow installation
replaces the declaration snapshot by default; pass `Replace: ferricstore.Bool(false)`
to request a patch explicitly. Policy reads and writes return a typed snapshot:

```go
previous, err := client.PolicyGet(ctx, "order", "")
if err != nil {
	return err
}

updated, err := client.SetPolicy(ctx, "order", ferricstore.PolicyOptions{
	ExpectedGeneration: ferricstore.Int64(previous.Generation),
	StatePolicies: map[string]ferricstore.FlowStatePolicy{
		"charge": {Mode: ferricstore.FlowStateModeFIFO},
	},
})
if errors.Is(err, ferricstore.ErrStalePolicyGeneration) {
	// Reload the policy and resolve the concurrent edit; CAS writes are not retried.
}
if err != nil {
	return err
}
fmt.Printf("installed policy generation %d\n", updated.Generation)
```

Generations must be in `0..9_007_199_254_740_991`. FIFO ordering is enforced
by FerricStore per `(type, state, partition_key)`, so worker concurrency can
remain greater than one to process independent partitions concurrently.

### Fan-out and fan-in

A handler returns `WaitForChildren` to create child Flows and park the parent
in one fenced command. The parent waits in `WaitState` without a lease or a
worker. FerricStore moves it to `Success` once the group resolves, or to
`Failure` at the first failed child (unless `OnChildFailed` is `"ignore"`).
The handler for the success state reads every child's status and result with
`ChildResults`:

```go
report.State("split", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	return ferricstore.WaitForChildren([]ferricstore.ChildSpec{
		{ID: w.ID() + ":part:1", Type: "report-part", Payload: map[string]any{"part": 1}},
		{ID: w.ID() + ":part:2", Type: "report-part", Payload: map[string]any{"part": 2}},
	}, ferricstore.WaitForChildrenOptions{
		GroupID:   "parts",
		WaitState: "waiting_for_parts",
		Success:   "join",
		Failure:   "failed",
	}), nil
})

report.State("join", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	parts, err := w.ChildResults(ctx, "parts")
	if err != nil {
		return nil, err
	}
	results := make([]any, 0, len(parts.Children))
	for _, child := range parts.Children {
		results = append(results, child.Result)
	}
	return ferricstore.CompleteWith(map[string]any{"parts": results}), nil
})
```

Return `WaitForChildren` rather than calling `SpawnChildren` and then
transitioning: a fast child can finish before the transition commits.
`Wait` is `"all"` (the default) or `"any"`. Children are ordered by id, and
each one's `Status` is `running`, `completed`, `failed`, or `cancelled`.
Fan-in needs FerricStore 0.11.19 or newer. See
[`examples/fanout`](examples/fanout/main.go) for the complete program.

### Forks

To rerun a step under new code without touching the run, fork it at one of its
history events (FerricStore 0.12.25+). Forks go to an isolated lane that only
claims naming the fork group and arm see:

```go
fork, err := client.Fork(ctx, ferricstore.ForkOptions{
	ID: "order-1", ToEvent: eventID, Group: "bench-retry-fix", Arm: "b", Count: 5,
})

jobs, err := client.ClaimDue(ctx, ferricstore.ClaimDueOptions{
	Type: "order", State: "charging", Worker: "bench-v2",
	ForkGroup: "bench-retry-fix", ForkArm: "b",
})

group, err := client.ForkGet(ctx, "bench-retry-fix") // counts and runs by arm
_, err = client.ForkCancel(ctx, "bench-retry-fix", "bench done")
```

## Flow Query Planner

FerricStore 0.10.0 replaces the collection read commands with bounded FQL1.
Queries use named scalar parameters and return a versioned page or exact count
with quality and resource-usage metadata:

```go
query := `FROM runs
WHERE partition_key = @partition AND type = @type AND state = @state
ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS`

params := map[string]any{
	"partition": "partition-a",
	"type":      "order",
	"state":     "failed",
}
page, err := client.FlowQuery(ctx, query, params)
if err != nil {
	var queryErr *ferricstore.FlowQueryError
	if errors.As(err, &queryErr) {
		log.Printf("%s at %+v: %s", queryErr.Code, queryErr.Position, queryErr.Hint)
	}
	return err
}
```

Select a sparse result map by adding up to 32 source-specific fields after
`RETURN RECORD` or `RETURN RECORDS`, for example
`RETURN RECORDS (run_id, state, attribute['customer'])`. A bare return keeps the
complete public record. Projection runs after authorization, authoritative
recheck, ordering, and cursor calculation: it reduces retained result data,
encoding, network, and client decoding work, but not index scans or hydration.

Build the return clause with source-aware selectors instead of hand-quoting
metadata names:

```go
customer, err := ferricstore.FlowAttributeProjection("customer")
projected, err := ferricstore.ProjectFlowQuery(
	"FROM runs WHERE partition_key = @partition AND run_id = @run",
	ferricstore.FlowProjectionRecord,
	ferricstore.FlowRunID,
	ferricstore.FlowRunState,
	customer,
)
page, err := client.FlowQuery(ctx, projected, params)
```

Pass `page.Page.Cursor` as a named parameter to the same query with
`CURSOR @cursor` before `RETURN RECORDS`. Cursors are authenticated and bound
to the original query, parameters, ordering, and index generation.

Inspect plans without returning data, or execute a bounded plan only for its
actual usage counters:

```go
planned, err := client.FlowExplain(ctx, query, params)
analyzed, err := client.FlowExplainAnalyze(ctx, query, params)
indexes, err := client.FlowQueryIndexes(ctx)
```

`FlowQueryIndexes` is an admin command and exposes index generations, build and
validation progress, retirement, service health, statistics freshness,
`CoveringFields`, and `Format`. The format fields are opaque codec identities;
`Counter` is empty when an index has no exact-count prefix. A format change
requires rebuilding derived query state, not rewriting authoritative Flow data.
`List`, `Search`, `Terminals`, `Failures`, `Stuck`, `ByParent`, `ByRoot`, and
`ByCorrelation` remain convenience APIs but now issue FQL. Their collection
forms require `PartitionKey`; query-index maintenance is eventual, and the removed
`IncludeCold` and `ConsistentProjection` behaviors are rejected instead of
silently changing query guarantees.

## Native Events and Flow Wake Signals

FerricStore can send native protocol events over the same multiplexed client connection. Use this for wake hints, then still claim work through FerricFlow so leases and fencing stay correct.

```go
pubsub, err := client.OpenPubSub()
if err != nil {
	return err
}

_, err = pubsub.SubscribeFlowWake(ctx, ferricstore.FlowWakeSubscriptionOptions{
	Type:  "email",
	State: "queued",
	Limit: ferricstore.Int(100),
})
if err != nil {
	return err
}

event, err := pubsub.NextEvent(ctx)
if err != nil {
	return err
}
if event.Name == "FLOW_WAKE" {
	// Wake your worker loop and call ClaimDue/ClaimJobs for the advertised type/state.
}
```

Use `OpenPubSub` when you want events on the existing native multiplexed connection. Use one shared pub/sub consumer per client; multiple shared consumers compete for the same event buffer. Use `NewPubSub` or `NewPubSubFromURL` when you want an isolated long-lived pub/sub connection.

Shared native events are delivered through a bounded client buffer. If the buffer is full, the SDK drops new events instead of blocking normal command responses. Check `client.DroppedEvents()` or `pubsub.DroppedEvents()` if wake/event loss matters to your worker loop.

Reconnect is enabled by default with one conservative retry. The SDK reconnects when the socket is already closed or HELLO/connection setup failed before the command was accepted. FerricStore `busy` and `reroute` errors are replayed at most once only when the response supplies both `retryable: true` and `safe_to_retry: true`; `retry_after_ms` is honored. Generation-CAS mutations are never replayed. Context cancellation and transport failures after a mutation may have reached the server, so those unknown outcomes are never replayed. Disable reconnect with `ferricstore.WithNativeReconnect(0)`.

```go
client := ferricstore.NewClient(
	"127.0.0.1:6388",
	ferricstore.WithNativeOptions(ferricstore.WithNativeReconnect(0)),
)
```

`WithNativeOptions` configures only executors owned by `NewClient` and
`NewClientFromURL`. When using `NewClientWithExecutor`, pass native options to
`NewNativeExecutor` itself; the client never mutates a caller-owned executor.

Native options also configure timeout, heartbeat, TLS, credentials, and client name:

```go
client := ferricstore.NewClient(
	"ferricstore.example.com:6389",
	ferricstore.WithNativeOptions(
		ferricstore.WithNativeTLS(tlsConfig),
		ferricstore.WithNativeCredentials("default", password),
		ferricstore.WithNativeClientName("orders-api"),
	),
)
```

For clustered servers, use the topology-aware executor. It probes `SHARDS`, routes single-shard key commands to the learned leader endpoint, and rejects learned endpoints unless they match an exact seed host+port or an explicit trusted host.

```go
client, err := ferricstore.NewTopologyClientFromURLs(
	[]string{"ferrics://ferricstore.example.com:6389"},
	ferricstore.WithTopologyNativeOptions(
		ferricstore.WithNativeCredentials("default", password),
	),
	ferricstore.WithTopologyClientOptions(
		ferricstore.WithCodec(ferricstore.JSONCodec{}),
	),
)
if err != nil {
	return err
}
defer func() { _ = client.Close() }()
```

Topology commands honor structured reroute responses and replay at most once,
only when the server explicitly returns both `retryable: true` and
`safe_to_retry: true`. For a new
server/module command that the SDK cannot infer a routing key for, provide the
key explicitly:

```go
value, err := client.CommandForKey(ctx, "tenant:42", "MODULE.CUSTOM", "argument")
```

The seed URL scheme selects the transport for every learned endpoint. Use
`ferrics://` for TLS; topology construction rejects native TLS options that
conflict with the seed scheme.

## Stores

Typed helpers cover common FerricStore data structures:

```go
_ = client.KV().Set(ctx, "tenant:1:profile", map[string]any{"plan": "pro"})
profile, _ := client.KV().Get(ctx, "tenant:1:profile")

_, _ = client.Hash().Set(ctx, "order:1", "status", "paid")
_, _ = client.ListStore().RPush(ctx, "outbox", "event-1")
_, _ = client.SetStore().Add(ctx, "seen", "event-1")

_, _ = client.TopK().ReserveWithOptions(ctx, "popular", 100, ferricstore.TopKReserveOptions{
	Width: ferricstore.Int64(200),
	Depth: ferricstore.Int64(7),
})
_, _ = client.TopK().IncrBy(ctx, "popular", ferricstore.TopKIncrement{Item: "search", Count: 3})
entries, _ := client.TopK().ListWithCount(ctx, "popular")
```

Available store helpers include KV, hash, list, set, sorted set, stream, bitmap, HyperLogLog, geo, Bloom, Cuckoo, Count-Min Sketch, TopK, and TDigest. FerricStore JSON document commands are not exposed by this SDK because the current server does not support them.

## Value Refs

Use value refs for larger durable values that should be attached to workflow state by reference.

```go
put, err := client.ValuePut(ctx, map[string]any{"score": 98}, ferricstore.ValuePutOptions{
	PartitionKey: "tenant:1",
	TTLMS:        ferricstore.Int64(3600000),
})
putFields := put.(map[string]any)
ref := putFields["ref"].(string)

values, err := client.ValueMGet(ctx, []string{ref}, nil)
```

`PutValue` writes a named value onto an existing owner Flow. Named values do not
accept a TTL; they inherit the owner Flow's retention policy.

## Attributes, Schedules, Governance

Workflow attributes are indexed metadata for debugging and search. They are separate from payload bytes.

```go
_, err := client.Create(ctx, ferricstore.CreateOptions{
	ID:         "order-1",
	Type:       "order",
	State:      "validate",
	Payload:    map[string]any{"amount": 42},
	Attributes: map[string]any{"tenant": "acme", "region": "us"},
})

orders, err := client.List(ctx, "order", ferricstore.ReadOptions{
	Attributes: map[string]any{"tenant": "acme"},
	Count:      ferricstore.Int(100),
})
```

Schedules create flows from durable time rules:

```go
schedule, err := client.ScheduleCreate(ctx, "daily-report", ferricstore.ScheduleOptions{
	Cron:     "0 9 * * *",
	Timezone: "America/New_York",
	Target: map[string]any{
		"type":      "report",
		"state":     "queued",
		"id_prefix": "report-",
	},
	Overwrite: ferricstore.Bool(true),
})
```

Overdue interval schedules use bounded `fire_once` catch-up. Recovery creates
one target, reports the additional elapsed periods through `Coalesced`, and
sets the next run one full interval after recovery:

```go
schedule, err := client.ScheduleCreate(ctx, "billing-sweep", ferricstore.ScheduleOptions{
	Kind:          "interval",
	EveryMS:       ferricstore.Int64(60_000),
	CatchupPolicy: "fire_once",
	Target: map[string]any{
		"type":      "billing",
		"id_prefix": "billing-sweep",
	},
})
```

Schedule reads expose the complete recurrence configuration through
`CreatedAtMS`, `EveryMS`, `Cron`, `Timezone`, `OverlapPolicy`, and
`OverlapRetryMS`, in addition to `CatchupPolicy`, `CoalescedCount`,
`LastCoalescedCount`, and `LastCatchupAtMS`. `EveryMS` and
`OverlapRetryMS` are `*int64`; `Cron` is empty when the canonical server value
is null. Nullable timestamps such as `NextRunAtMS` and `LastCatchupAtMS` are
also `*int64`, preserving the distinction between null and Unix epoch zero.
`ScheduleFireDue`
returns the batch `Coalesced` total. Its `Errors` entries correspond to
claimed schedules; `ClaimError` separately reports a failure to request a
later wave after completed outcomes were preserved. Catch-up is separate from
`OverlapPolicy`, which controls an active previous target. `fire_once` is the
default and only catch-up policy for interval schedules; other schedule kinds
reject it. The server's built-in scheduler normally owns due execution. Use
`ScheduleFireDue` only for tests, administration, or a deployment
that deliberately disables the built-in runner and supplies a custom one.

Recurring targets reject a fixed `id`. Set `id_prefix` to choose their
generated prefix, or omit it to use the schedule ID. Schedule records may
briefly have state `running` while the server holds a due-execution lease.
Bounded catch-up is interval-only; overdue cron schedules advance one matching
occurrence per successful automatic fire.
When recurrence planning fails, `State` is `failed`, `EndReason` is
`planning_failed`, and `LastPlanningError` contains the actionable error.

Schedules can be paused, resumed, deleted, manually fired, and listed:

```go
_, _ = client.SchedulePause(ctx, "daily-report", ferricstore.ScheduleStatusOptions{})
_, _ = client.ScheduleResume(ctx, "daily-report", ferricstore.ScheduleStatusOptions{})
fire, _ := client.ScheduleFire(ctx, "daily-report", ferricstore.ScheduleFireOptions{})
_ = client.ScheduleDelete(ctx, "daily-report", ferricstore.ScheduleStatusOptions{})
due, _ := client.ScheduleFireDue(ctx, ferricstore.ScheduleFireDueOptions{Limit: ferricstore.Int(100)})
schedules, _ := client.ScheduleList(ctx, ferricstore.ScheduleListOptions{Count: ferricstore.Int(100)})
```

Governance helpers expose approvals, budgets, limits, effects, and circuit breakers without dropping to raw commands:

```go
approval, err := client.ApprovalRequest(ctx, "approval-1", ferricstore.ApprovalRequestOptions{
	FlowID:      "order-1",
	Scope:       "tenant:acme:refund",
	RequestedBy: "worker-1",
	Assignees:   []string{"ops@example.com"},
})

budget, err := client.BudgetReserve(ctx, "llm:tenant:acme", 100, ferricstore.Int64(10_000), ferricstore.Int64(60_000), "reservation-1", nil)
```

FerricStore releases distributed-limit credits only by the exact
reservation IDs returned from `LimitSpend`:

```go
released, err := client.LimitRelease(ctx, "api:tenant:acme", ferricstore.LimitReleaseOptions{
	ShardID:        spend.ShardID,
	ReservationIDs: spend.ReservationIDs,
})
```

The SDK has no amount-only release fallback.

Circuit breakers are cheap reads in the normal path and explicit writes when the circuit changes:

```go
status, err := client.CircuitGet(ctx, "vendor:payments")
if status != nil && status.Status == "open" {
	return fmt.Errorf("payments circuit open")
}

_, _ = client.CircuitOpen(ctx, "vendor:payments", ferricstore.Int64(30_000), nil, nil)
_, _ = client.CircuitClose(ctx, "vendor:payments", nil)
```

## Prometheus Metrics

Use `FerricStoreMetricsText` to retrieve the server's Prometheus exposition
without parsing or normalization:

```go
scrape, err := client.FerricStoreMetricsText(ctx)
```

The raw text preserves comments, metric types, labels, duplicate samples,
timestamps, and numeric spellings. `FerricStoreMetrics` remains available only
for source compatibility with Go SDK v0.1.6; its map representation is lossy
and is deprecated.

## Toolchain

The module requires Go 1.24 or newer. This repo pins Go 1.26.12 for development and release verification with mise:

```bash
brew install mise
mise trust ./mise.toml
mise exec -- go test ./...
```

Before release, run the compatibility, fuzz, stress/performance, and three Docker-backed integration gates:

```bash
./scripts/api-compat.sh
./scripts/fuzz-smoke.sh
./scripts/stress.sh
./scripts/integration-docker.sh
./scripts/integration-security-docker.sh
./scripts/integration-cluster-docker.sh
```

`api-compat.sh` compares the exported API with the release named in `.api-baseline`; any removal or incompatible signature change fails the gate. The security suite covers protected mode, ACLs, TLS verification, and mTLS. The cluster suite starts three real nodes and exercises learned routing and failover.

For release gating against a server image that should support every current command,
enable strict command coverage:

```bash
FERRICSTORE_STRICT_COMMAND_COVERAGE=1 FERRICSTORE_IMAGE=quay.io/ferricstore/ferricstore:<version> ./scripts/integration-docker.sh
```

## Examples

Run examples against the compose server:

```bash
mise exec -- go run ./examples/durable_queue
mise exec -- go run ./examples/state_workflow
mise exec -- go run ./examples/fanout
mise exec -- go run ./examples/signals
mise exec -- go run ./examples/value_refs
mise exec -- go run ./examples/kv_store
mise exec -- go run ./examples/large_payloads
```

## Benchmark

```bash
mise exec -- go run ./cmd/dbos-style-benchmark \
  --mode queued \
  --transport many \
  --flows 100000 \
  --workers 16 \
  --producers 4 \
  --partitions 16 \
  --claim-batch-size 250 \
  --create-batch-size 500 \
  --wake-coalesce-ms 0
```

KV throughput benchmark:

```bash
mise exec -- go run ./cmd/kv-benchmark \
  --mode set \
  --requests 1000000 \
  --clients 800 \
  --pipeline 50 \
  --value-bytes 256
```

The large `--clients`/`--pipeline` values are benchmark tuning knobs, not SDK defaults.

See:

- [docs/design.md](docs/design.md)
- [docs/python-parity.md](docs/python-parity.md)
- [docs/api.md](docs/api.md)
- [docs/benchmark.md](docs/benchmark.md)
