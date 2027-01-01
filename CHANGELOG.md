# Changelog

## Unreleased

## 0.24.0 - 2027-01-01

- Add Preferred States support for `ferricstore2` (`v0.2.18` or newer, ADR-066):
  `ClaimDueOptions.PreferStates` and `ClaimDueOptions.PreferWindowMS` across
  `ClaimDue`, `ClaimJobs`, `CompleteAndClaim`, and `OpenPushSubscription`, plus
  `WorkerOptions.PreferStates`, `WorkerOptions.PreferStatesFunc`, and
  `WorkerOptions.PreferWindowMS`, with compact binary (`0x40` / `0xC0`) and
  text (`PREFER_STATES`, `PREFER_WINDOW_MS`) wire encodings, local validation
  (1..16 unique non-empty states, rejecting `"running"` and `"any"`, validating
  against `State`/`States`, and enforcing
  `max(1, len(PreferPartitions)) * max(1, len(PreferStates)) <= 64`), and local
  handshake capability gating via `claim_state_preference`
  (`ErrClaimStatePreferenceUnsupported`), including mapped HTTP refusals on
  older servers.
- Add Worker Heartbeat and opt-in Worker Pool support for `ferricstore2`
  (`v0.2.18` or newer, ADR-067): `Client.WorkerHeartbeat` (`0x0263`),
  `Client.WorkerLeave` (`0x0264`), and `Client.ListWorkers` (`0x0265`),
  leader-routed in `TopologyNativeExecutor` and locally gated on handshake
  capability `worker_heartbeat` (`ErrWorkerHeartbeatUnsupported`), plus opt-in
  `WorkerPoolOptions` (`WorkerOptions.WorkerPool` on `QueueWorker` and
  `WorkflowWorker`, and `PushSubscriptionOptions.WorkerPool` on
  `FlowPushSubscription`) with periodic `TTLMS / 3` heartbeats, settling-aware
  partition adoption, unique UTF-8-safe generated pool member names (bounded to
  256 bytes without splitting multi-byte runes), automatic slicing to
  `min(16, 64 / max(1, len(PreferStates)))`, and clean `FLOW.WORKER_LEAVE`
  after draining held Flows.
- Add zero-leak per-subscription-ID draining push preference switches
  (`FlowPushSubscription.UpdatePreferences` and `WorkerPool` updates): opens
  replacement subscriptions with `InitialCredits: 0` registered before swap,
  tracks credits and in-flight grants per subscription ID, drains prior
  subscriptions until `credits <= 0` and `inFlightGrants == 0` before
  asynchronous `UNSUBSCRIBE` (capped at 16 concurrent draining subscriptions),
  asynchronously transfers remaining credits onto the active subscription if
  the server closes a draining subscription early, coalesces pool updates
  asynchronously and retries refused or timed-out switches on subsequent
  heartbeats without stalling the heartbeat loop, and abandons timed-out or
  cancelled `SUBSCRIBE`/`UNSUBSCRIBE` control requests cleanly while preserving
  the active connection and issuing a best-effort `UNSUBSCRIBE` cleanup.
- Add Finished Flow S3 Archive support for `ferricstore2` (`v0.2.18` or newer,
  ADR-068): type-level `PolicyOptions.Archive` / `PolicyOptions.ClearArchive`
  and `PolicySnapshot.Archive`; `Client.ArchiveStatus` (`0x0266`),
  `Client.ArchiveGet` (`0x0267`), `Client.ArchiveList` (`0x0268`),
  `Client.IterArchiveList` / `ArchiveListIterator` (paging across empty pages
  with non-empty cursors and deduplicating `(PartitionKey, ID, Version)`),
  `Client.ArchiveRestore` (`0x0269`, classifying `ErrArchiveAlreadyExists`,
  `ErrArchiveNotFound`, `ErrArchiveLaterRunUncertain`, and `ErrArchiveBusy` via
  `*ArchiveError`), and `Client.ArchiveErase` (`0x026A`, defaulting to a 60s
  timeout when `ctx` has no deadline); locally gated on handshake capability
  `flow_archive` (`ErrFlowArchiveUnsupported`) with leader routing for
  status/restore/erase and any-member routing for get/list.
- Update `scripts/ensure-ferricstore2.sh`, CI integration workflows, and
  documentation to target `ferricstore2` `v0.2.18`, and stabilize the
  `docs/queries.md` runnable example's `updated_at_ms` ordering.

## 0.23.0 - 2026-12-31

- Add temporary logins API for `ferricstore2` (`v0.2.17` or newer):
  `Client.IssueTemporaryLogin`, `Client.RenewTemporaryLogin`,
  `Client.ListTemporaryLogins`, and `Client.RevokeTemporaryLogins`, along with
  `TemporaryLogin` (automatically redacting `Password` across `fmt`, `log/slog`,
  and JSON marshaling, plus `CanSelfRenew`), `TemporaryLoginRenewal`,
  `IssuedTemporaryLogin`, `IssueTemporaryLoginOptions`,
  `ListTemporaryLoginsOptions`, `RevokeTemporaryLoginsOptions`, and
  `LoginExpiringEvent`. See [Security and temporary logins](docs/security.md).
- Add automatic zero-config temporary login self-renewal for `QueueWorker`
  (`Start` and `RunForever`), `WorkflowWorker` (`Start` and `RunForever`), and
  `FlowPushSubscription` (`OpenPushSubscription`): clients authenticated as a
  non-`default` user probe for a self-renewable login (`MaxSeconds` ceiling),
  renew it in the background using clock-skew-safe monotonic scheduling
  calibrated from server timestamps, and gracefully drain held Flows at
  `MaxExpiresAtMs` or upon revocation/expiration while invoking
  `WorkerOptions.OnLoginExpiring` or `PushSubscriptionOptions.OnLoginExpiring`.
- Migrate CI workflows, integration test suites (`scripts/integration.sh`,
  `scripts/integration-security.sh`, `scripts/integration-cluster.sh`,
  `scripts/integration-http-tls.sh`, and `scripts/ensure-ferricstore2.sh`), and
  documentation to target Rust `ferricstore2` (`v0.2.17`) directly, retiring
  legacy Docker-based FerricStore test runners, `docker-compose.yml`, and
  `docs/stores.md`.

## 0.22.0 - 2026-12-27

- Add `ferricstore-check`, a command that finds mistakes in workflow code before it runs:
  a state without a handler, a loop without an end, an outcome that is not returned, a
  handler that returns `nil, nil`. It also points at work that a second run of a handler
  would do twice: calls without an idempotency key, keys that change with each run, and
  SQL such as `x = x + 1`. It reads the code only, and needs no server:
  `go run github.com/ferricstore/ferricstore-go/cmd/ferricstore-check ./...`. See
  [Check a workflow](docs/check.md).
- Correct what `WorkflowHandler` says about a handler that returns `nil` without an error:
  the worker fails the Flow for good and goes on. It does not stop.
- Fix the fan-out example. It gave a failed part the state `failed`, where only the server
  puts a Flow, so its handler for that never ran.
- Fix `TransitionMany` without a `LeaseToken` over the native protocol (`0x0211`):
  omit `lease_token` from the native item map instead of sending a literal `"-"`.
- Fix `SetPolicy` over HTTP and native: send `FLOW.POLICY.SET` as a structured
  command (`0x021E`) over HTTP so `FlowStatePolicy.MaxRunning` works over HTTP,
  preserve `COMMAND_EXEC` when type-level `RetentionTTLMS` / `HistoryMaxEvents`
  is sent alone (maintaining compatibility with FerricStore `0.11.4`–`0.12.26`),
  and encode type-level retention inside the `0x021E` `retention` map when
  combined with `MaxRunning` or `MaxReleases` (FerricStore `0.12.27+` /
  `ferricstore2`).
- Fix `NativeExecutor` waiting-lane management: stop double-allocating mismatched
  lanes on blocking `Pipeline` calls, preserve caller-pinned lanes, reset
  waiting-lane state cleanly across reconnects (ignoring stale releases from prior
  connections), and reserve waiting lanes within `max_lanes_per_connection` while
  keeping at least one data lane.
- Fix `FLOW.CLAIM_DUE` and `FLOW.SCHEDULE.FIRE_DUE` with `BLOCK 0` / `BLOCK_MS 0`
  (including compact `ClaimDue` / `CompleteAndClaim`) so indefinite waits disable
  the default timeout and use a waiting lane.
- Fix worker lease renewal goroutine leaks without disrupting shared connections:
  stop scheduling new renewal ticks or calls before `RunOnce` / `Drain` returns,
  check cancellation before acquiring renewal concurrency slots, and wait up to a
  short cap for already-in-flight `ExtendLease` RPCs without canceling them on
  the shared TCP connection. Also prevent a drain timeout race where a fast
  handler could settle a timed-out job as retried instead of released.
- Fix `WorkflowWorker` outcome error classification so pre-send auth, backpressure,
  and closed-client errors are not misclassified as unstorable outcomes that fail
  healthy Flows, while genuine codec, payload-size, and invalid handler outcome
  errors (such as FIFO priority violations or invalid transition options) fail
  only that Flow and let the worker continue.
- Harden batch, native-decoder, governance, and hydration edge cases: validate
  non-error items in partial-refusal batch replies (`recordsOrNil`), restrict
  first-wins duplicate native map keys to non-OK error frames while rejecting
  duplicate keys on `STATUS_OK` maps, add `GovernanceConflict`
  (`GOVERNANCE_CONFLICT`), recognize `"Governance limit exceeded"` and `"ERR "`
  prefixed limit-exhaustion messages, fall back to `HTTPError.Code` in
  `HTTPError.As`, clear `FlowRecord.PayloadOmitted` once hydrated, recompute
  `FlowRecord.FailureReason` when `GetWithPayload` hydrates omitted errors, and
  never store `{"value_omitted": true, ...}` omission maps as hydrated values.

## 0.21.0 - 2026-12-26

- Fix a workflow worker that ran the handler of the wrong state after a crash. A
  claim for one state also brings Flows whose lease ran out in another one, and
  the worker ran the handler of the state it had asked for: an order whose worker
  died in `charge` could be shipped without a charge. The worker now runs the
  handler of the state the Flow is in, and puts the Flow back when it does not
  work on that state. So a state that `Step` or `Advance` moves to needs a handler.

- Workers extend the lease of every Flow they hold until its handler is done. A handler
  may now take longer than `LeaseMS`, which says only how long the work of a crashed
  worker waits for another one. `WorkerOptions.LeaseRenewal` turns it off. A `Step`
  in a handler holds the Flow for the lease of the worker, not for 30 seconds.
- Workers go on after trouble that used to end them: a Flow that another worker took is
  counted in the new `Lost` of the result, and after a lost connection `RunForever` and
  `Start` ask again until the server is back. They end when the server refuses the
  password or the rights, when it was never reached, and with `ErrorPolicyReturn`.
  `WorkerOptions.Logger` is told of the rest.
- Fix Flows that ran twice when the server refused one Flow of a batch: the others keep
  their results. `CompleteMany` and its siblings return a `*FlowItemsError` that names
  the refused items, where they said nothing before.
- A handler that returns something the codec cannot store ends its Flow as `failed` with
  a clear error. It used to end the worker after the work was done.
- Add `FlowStatePolicy.MaxRunning`, `RetentionTTLMS` and `HistoryMaxEvents`. Workers of
  a type with a running limit ask for fewer Flows when the limit is near, and wait when
  it is reached.
- Add `*GovernanceError`, with a `Reason` and `RetryAfter`, for refusals by budgets,
  limits, circuits, approvals and effects: find it with `errors.As`. The refusals of
  FerricStore 0.12.26 and older no longer end the connection.
- **Changed:** the server's clock counts for single commands and claims. The SDK no longer
  sends this machine's time unless you set `NowMS`, so a wrong clock no longer delays new
  work or shortens leases.
- Commands that wait at the server (`BlockMS`, `BLPop`, `XRead` with `Block`,
  `FetchOrCompute`) no longer hold up other calls on the same connection.
- Add `GetWithPayload`, which brings the payload, the result and the error of a Flow,
  and `FlowRecord.Result`; `ChildSpec.State`; `WorkerOptions.ClaimValues`, which
  `WorkflowContext.Value` reads; `LimitSpendWithOptions` with a `TTLMS`.
- Fix calls that always failed: `AddWithOptions` of a sorted set with one or three
  options, `TransitionMany` for Flows that wait and have no lease, `SpawnChildren` with
  `Wait: "none"` and no `Failure`, and `ByParent`, `ByRoot` and `ByCorrelation` with
  `Attributes` or `TerminalOnly`. `SpawnChildren` says which state is missing before
  anything is sent.
- Fix values over 64 KiB on ferricstore2: a `Step` that was done before, `ValueMGet`
  without a limit and `ChildResults` answered `{"value_size": ...}`, or an error of the
  codec, where the value belongs. They bring it whole now, and `ValueMGet` with a limit
  works with `JSONCodec`.
- Fix answers that were not what the comments said: `ReturnRecord` gives the Flow, and
  `StringCodec` stores `[]byte` as text and not as a list of numbers.

- Document the whole SDK. Every exported item has a comment that says what it is
  for, and every function and options type shows an example. The package page has
  an overview and runnable examples, and the README is now a front page for the
  guides in `docs/`. Tests refuse an exported item without a comment, a link that
  leads nowhere, and an example that does not compile; the integration tests run
  the examples against a server.
- `CompleteAndClaim` at a full running limit returns a claim error matching
  `*GovernanceError` with the reason `GovernanceLimitExhausted`, so callers using
  `CompleteAndClaim` can wait for room instead of treating it as an unknown error.

## 0.20.0 - 2026-12-24

- Format `(*FlowQueryError).Error()` to surface diagnostic message (falling
  back to code), `[code]`, `(line X, column Y, byte Z)` position, detail, and
  `Hint:` text when present; expand README and GoDoc coverage for FQL1
  queries and pitfalls, `Client.History` (`FLOW.HISTORY`), Flow read helpers,
  and running against `ferricstore2`.
- Deprecate legacy Elixir-only `FERRICSTORE.TELEMETRY` wrappers
  `Client.TelemetryFlowQuery` and `Client.FlowHistory` (unsupported on
  `ferricstore2` and embedded nodes) in favor of `Client.FlowQuery`
  (`FLOW.QUERY` / FQL1) and `Client.History` (`FLOW.HISTORY`).

## 0.19.0 - 2026-12-23

- Release claimed Flows (ferricstore2 0.2.11 or newer): `Client.Release` and
  `Client.ReleaseMany` hand leased Flows back with no attempt spent, with an
  optional `RunAtMS` and a `Reason` of up to 64 bytes. A handler does the same
  by returning `ReleaseWith(reason)`: a queue handler as its error, a workflow
  handler as its outcome or error. `PolicyOptions.MaxReleases` and
  `PolicySnapshot.MaxReleases` limit how often, `FlowRecord.Releases` counts,
  and worker results count `Released`. `*ReleaseItemsError` names the items a
  server rejected. Native opcodes 0x0261 and 0x0262. In a group, the commands
  need `CLUSTER.UPGRADE FINALIZE` first.
- `QueueWorkerHandle.Drain` and `WorkflowWorkerHandle.Drain` stop a started
  worker and hand its Flows back: those not started at once, those still
  running when the timeout (25 seconds) is up, after their contexts are
  canceled.
- Preferred partitions (ferricstore2 0.2.12 or newer): `PreferPartitions` on
  `ClaimDueOptions`, `ReclaimOptions` and `WorkerOptions` names up to 16
  partitions a claim takes Flows from first, best first; `PreferWindowMS` bounds
  how long another Flow can be passed over for them. A worker whose preference
  changes sets `PreferPartitionsFunc`. `CompleteAndClaim` and
  `OpenPushSubscription` take both too. Older servers refuse a claim that
  prefers.
- Harden claim preference failover and validation: reset negotiated
  `claim_preference` and response codecs on disconnect so `ClaimDue`,
  `Reclaim`, and `CompleteAndClaim` fall back cleanly after reconnecting to
  pre-0.2.12 servers; enforce `PreferWindowMS` upper bound (`4294967295`) even
  when preferences are empty or dynamic; and allow `PREFER_PARTITIONS 0` in
  native typed-map query option parsing.
- Harden worker drain and `ReleaseWith` semantics: honor caller context
  cancellation and deadlines for normal `ReleaseWith` outcomes, bound detached
  drain releases with a 30-second timeout, skip stale drain releases and
  preserve `ErrDurableMutationUncertain` and drain-release timeout errors even
  when the worker context is canceled, and release refreshed claims adopted
  after drain hand-back.
- Add a zero-reflection `[]string` fast path for native wire encoding.

## 0.18.0 - 2026-12-11

- Native `HELLO` now requests `flow_claim_jobs_v1`, `flow_query_result_v1`,
  `flow_record_v1`, and `ok_list_v1` in `compact_response_codecs` (plus
  `pubsub_batch_v1` when advertised) while keeping `compact_flow_responses: false`
  so Elixir FerricStore servers preserve full-record `ClaimDue` replies and
  servers with per-codec selection (`ferricstore2`) enable each listed codec.

## 0.17.0 - 2026-12-11

- `Client.CompleteAndClaim` completes claimed jobs and claims the next batch
  in one `FLOW.COMPLETE_AND_CLAIM` round trip (native opcode 0x025C) when the
  server advertises `flow_complete_and_claim_v1` (ferricstore2 0.2.2 or
  newer). Otherwise it runs `CompleteMany`, then `ClaimJobs`, decided before
  sending, so a request the server may have run is never sent again;
  `NoFallback` returns `ErrFlowCompleteAndClaimUnsupported` instead. Each side
  reports on its own: `Claimed` keeps the leased jobs when completions fail,
  and `*CompleteItemsError` names rejected completions.
- Credit-based push delivery (ferricstore2 0.2.2 or newer, codec
  `flow_push_batch_v1`): `Client.OpenPushSubscription` returns a
  `FlowPushSubscription` with `Next`, `GrantCredits` (sent without a reply
  frame) and `Close`. A subscription ends with its connection
  (`ErrFlowPushConnectionLost`) or when the server ends it (its
  `NativeError`). Native opcodes 0x025D-0x0260.
- Build, test and release with Go 1.26.12, which fixes GO-2026-7049,
  GO-2026-7051 and GO-2026-7052 in `net/http`.

## 0.16.0 - 2026-12-05

- Flow forks (FerricStore 0.12.25+): `Client.Fork` copies a Flow as it stood at
  a history event into isolated runs of a fork group's arm; `ForkGet`
  summarizes a group by arm and `ForkCancel` closes it. `ClaimDueOptions`
  gains `ForkGroup` and `ForkArm` to claim one arm (not with a partition); fork
  claims skip the compact claim payload. Native opcodes 0x0259-0x025B.

## 0.15.0 - 2026-12-04

- Queue workers and workflow handlers got a nil payload above 64 KiB: a claim
  returns such payloads as a reference, and the SDK never read it. `ClaimDue`
  and `Reclaim` now read every omitted payload in one `FLOW.VALUE.MGET` per
  batch, so `job.Payload` and `WorkflowContext.Payload()` are whole; a claim
  that sets `PayloadMaxBytes` keeps its limit. `StartAndClaim` gives back the
  payload its caller sent.
- `FlowRecord.PayloadRef`, `PayloadSize` and `PayloadOmitted` report where a
  payload left out of a read is and how big it is.
- A client without credentials could not send a request above 64 KiB, so it
  could not create a Flow with a payload that large, even on a server that does
  not require `AUTH`. The client now limits requests before `AUTH` only when
  the server requires it, as the server does.
- `examples/large_payloads` and a README section on large payloads.

## 0.14.1 - 2026-11-14

- Over HTTP, `SpawnChildren` and `WaitForChildren` send `FLOW.SPAWN_CHILDREN`
  as a structured command, like `FLOW.CREATE`. The text form has no syntax for
  values or child attributes, so a fan-out with `Values`, per-child `Values` or
  `Attributes` failed over HTTP with `ERR syntax error`, `ERR flow items are
  required` or `ERR protocol error`. The native protocol was not affected.
- Build, test and release with Go 1.26.11, which fixes GO-2026-6859 in
  `net/http`. The module still requires Go 1.24 or newer.

## 0.14.0 - 2026-11-09

- Add `WaitForChildren`, a workflow outcome that creates child Flows and parks
  the parent in one fenced command, and `Client.ChildResults` and
  `WorkflowContext.ChildResults`, which read a child group's statuses and every
  child's result or error in one value read. Fan-in needs FerricStore 0.11.19
  or newer.
- `examples/fanout` is a complete fan-out and fan-in workflow built on them,
  and an integration test runs it against the server.
- `examples/fanout` sets `WaitState`. FerricStore requires it when a parent
  waits for its children, so the example failed with "child creation failed".

- Test against the immutable FerricStore OSS 0.12.19 image (from 0.12.18).
  The 0.11.4 compatibility floor remains unchanged.

## 0.13.1 - 2026-11-07

- Test against the immutable FerricStore OSS 0.12.18 image (from 0.12.17).
  The 0.11.4 compatibility floor remains unchanged.

## 0.13.0 - 2026-11-01

- Route the commands FerricStore 0.12.16 and 0.12.17 added by their keys:
  ZUNION, ZINTER, ZDIFF and their STORE forms, ZINTERCARD, ZRANGESTORE,
  ZRANGEBYLEX, ZREVRANGEBYLEX, ZLEXCOUNT, ZREMRANGEBYRANK/SCORE/LEX, ZMPOP,
  the stream group commands XPENDING, XCLAIM, XAUTOCLAIM and XSETID, and
  HMSET, TOUCH, LMPOP, LCS, SORT, SORT_RO, BITFIELD, BITFIELD_RO, HEXPIREAT,
  HPEXPIREAT, HPEXPIRETIME, BF.INSERT, CF.INSERT and CF.INSERTNX.
- Add sharded Pub/Sub: `PubSub.SSubscribe` and `PubSub.SUnsubscribe`, which
  reconnect replay restores like the other subscriptions, and
  `Client.SPublish`, `Client.PubSubShardChannels` and `Client.PubSubShardNumSub`.
  Shard messages arrive with `Kind` `"smessage"`, and SSUBSCRIBE
  acknowledgements count shard channels only, as the server's do.
- Refresh current-server integration and documentation pins to the immutable
  FerricStore OSS 0.12.17 image (from 0.11.24), so CI exercises sharded Pub/Sub
  and the other commands 0.12.17 added. The 0.11.4 compatibility floor remains
  unchanged.
- Refresh development and CI verification to Go 1.26.9 for the standard-library
  HTTP security fixes required by Govulncheck.
- Refresh development and CI verification to Go 1.26.10 for the `crypto/x509`
  fix (GO-2026-6809) required by Govulncheck.

## 0.12.5 - 2026-09-22

- Harden HTTP redirect origin checks so credentials and caller headers are
  not copied across unsafe origin changes, unsafe request bodies are not
  replayed, and redirect diagnostics do not expose URL secrets.
- Validate the release against FerricStore OSS 0.11.21 using its immutable
  Quay image pin while retaining the FerricStore 0.11.4 compatibility floor.

## 0.12.4 - 2026-09-20

- Enforce request deadlines after HTTP and native response decoding so late
  results cannot be returned or retried after the caller's deadline.
- Validate the release against FerricStore OSS 0.11.20 using its immutable
  Quay image pin while retaining the FerricStore 0.11.4 compatibility floor.

## 0.12.3 - 2026-09-19

- Preserve complete Flow records, payloads, selected values, lease metadata,
  and state metadata for claim and reclaim operations that request full records.
- Encode rewind reasons through the configured codec and cover nested retry
  policies plus native Flow worker-contract regressions with focused tests.
- Refresh the pinned current-server integration image to FerricStore OSS 0.11.19
  while retaining the FerricStore 0.11.4 compatibility-floor lane.

## 0.12.2 - 2026-09-01

- Keep the README SDK version aligned with the exported release version and
  document durable-step migration plus waiting-workflow lease handoff.
- Avoid seeding the Go proxy's negative per-version cache before a release tag
  exists; resolve the immutable module only after publishing its tag.

## 0.12.1 - 2026-09-01

- Classify HTTP 408, ambiguous gateway responses, unknown native statuses, and
  transport response loss as uncertain durable mutations so workers never
  apply a stale fallback write after a possible commit.
- Expose `RequestDelivery` and `RequestDeliveryFailure` for custom executors,
  while marking local validation, encoding, size, capacity, and closed-client
  failures as not sent.
- Make the release workflow validate the version and commit before publishing,
  then resume same-commit retries without duplicating immutable tags or GitHub
  releases.
- Reject whitespace-only durable step names before lease validation or network
  I/O, matching the stable-name contract across SDKs.

## 0.12.0 - 2026-08-31

- Add chainable `Client.Advance` and durable named `Client.Step` operations that
  infer workflow identity, logical state, lease, and fencing data from the
  claimed item and return a refreshed claim.
- Add workflow-context durable operations and replay-aware applied outcomes so
  handlers can release refreshed claims without pinning workers or issuing a
  second transition after a committed step.
- Fail closed on stale or inactive claims, malformed result references,
  missing committed values, incomplete responses, and uncertain mutation
  outcomes while preserving codec-consistent first-run and replay results.
- Cover real worker takeover, stale-writer fencing, external idempotency,
  response-loss recovery, waiting/signal continuation, and mixed batches over
  native TCP, authenticated TLS HTTP/1.1, and HTTP/2.
- Deprecate low-level `StepContinue` in favor of `Advance` for state changes or
  `Step` for durable closures.

## 0.11.11 - 2026-08-23

- Run the complete HTTP-compatible integration surface against an authenticated
  TLS listener in pull-request and release gates, with architecture contracts
  that preserve the stateless/native transport boundary and catalog coverage
  for every command classified as HTTP-supported.
- Decode structured `FLOW.QUERY` diagnostics returned by the HTTP gateway with
  the same validated error types and retry metadata as native TCP.
- Reject direct and `COMMAND_EXEC`-wrapped `FETCH_OR_COMPUTE*` commands locally
  because their ownership lifecycle requires a persistent native session.
- Serialize canonical native URLs through `net/url` so escaped host bytes and
  IPv6 zone identifiers remain valid and round-trip safely.
- Document the reproducible HTTPS integration runner, keep its temporary TLS
  directory owner-only, and delete the CA key before the container starts.
- Keep example failure output operation-specific and value-free so configured
  credentials and untrusted server responses cannot reach application logs.

## 0.11.10 - 2026-08-23

- Reject native control and event-subscription commands over stateless HTTP,
  including cluster-mode, monitor, replication-stream, sharded Pub/Sub, and
  connection-affine commands wrapped by `CommandExec`.
- Preserve `CommandExec` request context through the HTTP structured envelope,
  bound pointer indirection and pre-allocation item counts, distinguish caller
  cancellation from retryable transport failures, and parse both forms of the
  standard `Retry-After` header.
- Keep blocking list and stream reads available as long-lived HTTP requests and
  preserve their native timeout-budget semantics.
- Redact malformed HTTP URLs, validate TCP port ranges, and restore a clean
  lint gate for HTTP response cleanup.
- Add HTTP envelope fuzz coverage and allocation/runtime benchmark gates for
  100-command encode/decode paths.
- Drain a final buffered TCP Pub/Sub event before reconnect/replay so an event
  immediately followed by EOF cannot be stranded behind a new handshake.
- Validate the current native integration surface against the immutable
  FerricStore 0.11.10 multi-architecture image while retaining FerricStore
  0.11.4 as the minimum supported native server and native wire protocol v1.

## 0.11.9 - 2026-08-22

- Add stateless HTTP and HTTPS transports behind the existing command, Flow,
  and pipeline APIs while retaining native TCP as the default.
- Reuse HTTP/1.1 connections, negotiate and multiplex HTTP/2 over TLS, preserve
  caller headers across redirects, and bound batches, bodies, responses, and
  whole-request deadlines.
- Encode typed Flow commands through transport-neutral native descriptors,
  reject connection-affine operations locally, and cover the exact 67-command
  Flow surface against FerricStore HTTP and OSS 0.11.9.
- Preserve the FerricStore 0.11.4 native compatibility floor and native wire
  protocol v1.

## 0.11.7 - 2026-08-22

- Validate the unchanged native protocol v1 and FerricStore 0.11.4
  compatibility floor against FerricStore 0.11.8, including single-node,
  authenticated, and multi-node cluster integration.
- Keep the existing native TCP command, pipeline, topology, and Flow query
  behavior unchanged while FerricStore adds transport-neutral gateway support.

## 0.11.6 - 2026-08-19

- Validate the unchanged native protocol v1 and FerricStore 0.11.4 compatibility
  floor against FerricStore 0.11.6, including single-node and multi-node
  cluster integration.
- Move released-server integration from GHCR to the immutable FerricStore
  0.11.6 image on Quay.io.
- Update the verification toolchain to Go 1.26.6, which contains the standard
  library fixes for GO-2026-6090 and GO-2026-5972.

## 0.11.5 - 2026-08-03

- Negotiate FerricStore 0.11.5's compact Stream producer capability and encode
  homogeneous `XADD key * field value...` batches with mode 34 without
  allocating during wire planning. Legacy servers, explicit IDs, trimming,
  `NOMKSTREAM`, malformed pairs, and unsupported values retain the generic path.
- Correct compact SET/GET pipeline frame-budget accounting to include the full
  six-byte request header.
- Negotiate compact Pub/Sub mode 35 for homogeneous `PUBLISH` pipelines and
  expand negotiated `pubsub_batch_v1` envelopes into ordered logical messages
  before applying event queue limits. Legacy events and servers retain their
  existing paths.
- Retain FerricStore 0.11.4 as the minimum server and native wire protocol v1.

## 0.11.4 - 2026-07-28

- Decode and validate the complete durable-schedule recurrence response,
  including creation time, interval period, cron expression, timezone, and
  overlap retry configuration.
- Replace the transitional schedule overloads and generic result envelope with
  the typed beta schedule options and command-specific result contracts.
- Require FerricStore 0.11.4 while retaining native wire protocol v1.

## 0.11.2 - 2026-07-27

- Expose typed specialized-plan capabilities and the complete query-index
  service, field, lifecycle, validation, retirement, and statistics status.
- Enforce server-aligned parameter, diagnostic, cursor, quality, and usage
  bounds, including compact projected event identifiers.
- Propagate the transport timeout into the server-side query deadline with the
  existing context timer, retaining the owned native fast path and bounded
  response decoding.
- Pin live integration to the immutable FerricStore 0.11.3 image while keeping
  0.11.0 as the minimum compatible server and native wire protocol v1.

## 0.11.1 - 2026-07-26

- Validate the unchanged compact FQL1 query/result contract against
  FerricStore 0.11.2's fused index execution and corrected compact
  `EXPLAIN ANALYZE` response path.
- Pin live integration to the immutable FerricStore 0.11.2 image while keeping
  0.11.0 as the minimum compatible server and native wire protocol v1.

## 0.11.0 - 2026-07-26

- Require FerricStore 0.11.0 while retaining native wire protocol v1 and the
  existing FQL1 query/result contracts.
- Expose each query-index generation's bounded `CoveringFields` and opaque
  `Format` codec identities, including the nullable exact-counter format.
- Reject missing, duplicate, oversized, invalid UTF-8, or inconsistent index
  status metadata before returning it to callers, with live OSS integration
  coverage for the 0.11 catalog.

## 0.10.1 - 2026-07-24

- Require FerricStore 0.10.3 for result projections and the negotiated compact FQL1 result codec while retaining native wire protocol v1.
- Add source-aware `ProjectFlowQuery` selectors for bounded sparse run/event
  results and decode the shared server compact-result golden corpus in CI.
- Negotiate the named FQL1 result codec without enabling the broader compact
  Flow response surface, preserving full-record `ClaimDue` responses.

## 0.10.0 - 2026-07-23

- Require FerricStore 0.10.0 and negotiate the complete FQL1 request, result, explain, capability, shape, and native schema manifest during HELLO.
- Add typed `FlowQuery`, `FlowExplain`, `FlowExplainAnalyze`, and `FlowQueryIndexes` APIs with exact count/page shapes, authenticated cursors, resource usage, index lifecycle status, and actionable structured diagnostics.
- Compile `List`, `Search`, `Terminals`, `Failures`, `Stuck`, and lineage convenience reads into bounded FQL instead of sending the removed collection commands; collection helpers now require an explicit partition and reject unsupported cold or synchronous-projection options.
- Rename the unrelated management telemetry helper to `TelemetryFlowQuery`, the release's single audited pre-1.0 source break, so `FlowQuery` names the durable query surface.
- Keep FQL text opaque in topology-aware clients so the server's prepared-command contract remains the sole parser, ACL key discoverer, and shard router; validate query and index bounds before transport and preserve structured native errors through wrapped value or pointer transports.
- Add live pagination, count, explain/analyze, index-status, eventual-projection, convenience, and scoped ACL integration coverage against the pinned FerricStore 0.10.2 image.
- Reject incompatible index-status contracts during HELLO, validate FQL text and names as UTF-8 before I/O, enforce explain fingerprints, and preserve Flow metadata normalization in query conveniences.
- Reject collection shapes that cannot select a bounded index before transport; `FlowQueryIndexes(ctx)` lists the catalog while its optional single non-empty ID selects one index.
- Reject malformed UTF-8 query response text and quality labels over 64 bytes without converting invalid byte slices into retained strings.

## 0.9.0 - 2026-07-19

- Target FerricStore 0.9.1 while retaining native wire protocol v1 and require HELLO to advertise Flow policy replacement and generation-CAS fields.
- Add `Replace` and `ExpectedGeneration` policy options with safe-integer validation, deep-patch direct updates, and full-replacement workflow installs.
- Return typed `PolicySnapshot` values with monotonic generations and expose stale generation conflicts through `StalePolicyGenerationError` without replaying CAS mutations.
- Preserve worker concurrency while enforcing FIFO entry partition and priority constraints, with cross-partition FIFO, patch, replacement, and CAS integration coverage.
- Preserve timeout and no-replay metadata through `COMMAND_EXEC` and native pipelines, including generation-CAS and blocking commands.
- Isolate blocking calls from automatic batches, remove redundant policy-response normalization, and enforce runtime and allocation ceilings in CI.

## 0.8.2 - 2026-07-19

- Make the Linux TLS integration bind mount traversable by FerricStore's non-root container while keeping CA and client private keys owner-only.

## 0.8.1 - 2026-07-19

- Make Bloom sizing validation deterministic for subnormal error rates across supported architectures.
- Complete idempotent PubSub state replay across connection resets without weakening the SDK's unknown-outcome mutation policy.
- Decouple live Flow command coverage from unrelated cold-projection shard health while retaining strict history and rewind wire coverage.

## 0.8.0 - 2026-07-19

- Adopt the breaking FerricStore 0.8.0 beta contract while retaining native wire protocol v1 and declaring FerricStore 0.8.0 as the minimum server.
- Negotiate compact response opcodes and response limits through HELLO, reassemble interleaved chunk streams by lane/opcode/request identity, and bound aggregate response bytes.
- Require fetch ownership tokens and Flow lease/fencing tokens, add `max_active_ms`, canonical lineage, the v0.8 signal schema, absolute/keep-TTL SET options, and slot-local MSET/MSETNX validation.
- Follow explicit server retry dispositions and delays, fail closed on ambiguous post-send mutation outcomes, authenticate before larger frames, and prevent public access to reserved internal keys.
- Remove TopK decay, tokenless fetch completion, lineage aliases, rejected Retry/Rewind fields, unsupported Signal priority, and cross-shard MSET scattering.
- Replace TopK's shape-changing `List(..., withCount)` result with stable `List` and typed `ListWithCount` APIs, and preallocate maximum-size TopK batch commands.
- Decode every FerricStore 0.8 compact mixed-pipeline value shape and require exact reservation IDs for distributed-limit release.
- Use the dedicated v0.8 `FLOW.VALUE.PUT` opcode, including named-value options, and reject invalid named-value TTLs before encoding or transport.
- Remove Invocation helpers that have no command implementation in the exact FerricStore 0.8.0 server contract; retain trusted request context through `CommandExecWithContext`.

## 0.2.0 - 2026-07-16

- Honor structured status-5 reroutes, retry explicitly safe single-route commands and pipelines at most once, and keep topology PubSub subscriptions alive across learned-endpoint retirement.
- Make injected native executors configuration-immutable, validate policy acknowledgements fail-closed, bound manual buffers by command count and retained bytes, and add explicit routing for extension commands through `CommandForKey`.
- Accept both released and tokenized `FETCH_OR_COMPUTE` protocol shapes through additive APIs while preserving the v0.1.6 exported signatures.
- Add strict response validation across typed store, Flow administration, governance, PubSub, and native event surfaces so malformed protocol data fails instead of becoming plausible zero values.
- Handle connection-level native error frames, request cancellation, stale connections, reconnect generations, GOAWAY draining, and unsolicited frames without corrupting multiplexed requests.
- Add `SHARDS` topology discovery, exact endpoint trust checks, typed KV routing/scatter paths, snapshot-consistent refreshes, and real three-node routing/failover coverage.
- Add protected-mode, ACL, TLS verification, and mTLS integration coverage; pin the development and CI toolchain to Go 1.26.5 for the `crypto/tls` fix tracked as GO-2026-5856.
- Fix invalid URL authorities and expand bounded fuzz coverage for URLs, native values, compact responses, decoded surfaces, and round trips.
- Reduce compact claim-response decoding time and allocations, and add repeatable allocation, race-stress, and benchmark regression gates.
- Restore exported API compatibility with v0.1.6, adding opaque scan cursors and tokenized fetch-or-compute helpers without breaking existing callers.
- Add `FerricStoreMetricsText` as the canonical lossless Prometheus exposition API while retaining the deprecated v0.1.6 metrics-map API for source compatibility.
- Preserve FerricStore 0.7.5's amount-based `LimitRelease` contract and add non-downgrading exact reservation-ID release support for newer servers.
- Split large native, topology, Flow admin, store, and client files by responsibility and enforce a 525-line production-file ceiling.
- Pin Docker Compose and all integration/release jobs to FerricStore 0.7.5; gate releases on API compatibility, fuzzing, stress/performance, vulnerability scanning, and all live integration modes.
- Exercise recognized cluster errors, successful `FLOW.CANCEL_MANY`, stateful transactions/WATCH, buffering, autobatching, reconnect, cancellation, and strict command/version coverage against the released server.

## 0.1.6 - 2026-07-08

- Add opt-in FIFO/PARALLEL Flow state policies, queue/workflow policy installation, and FIFO priority guardrails.
- Add invocation definition/create/read/list helpers with request-context support.
- Encode `REQUEST_CONTEXT` into native `COMMAND_EXEC` payloads and fix explicit `COMMAND_EXEC` native payload shaping.
- Run Docker integration tests against FerricStore `0.7.5` by default.

## 0.1.5 - 2026-07-07

- Keep strict Docker integration coverage green against FerricStore `0.7.3` by exercising core fused Flow commands when state-meta Flow options are not supported by the server image.

## 0.1.4 - 2026-07-07

- Move the SDK package to the module root import path.
- Add typed FerricFlow command helpers for create, claim, transition, completion, retry, fail, cancel, rewind, history, indexes, children, policy, signals, value refs, and retention cleanup.
- Add queue and workflow helpers with concurrent `RunOnce` workers.
- Add long-running queue and workflow worker lifecycle helpers: `RunForever`, `Start`, `Stop`, `Join`, and `Stats`.
- Add opt-in automatic command batching with `NewAutoBatchClient` and `AutoBatchExecutor`.
- Add store helpers for KV, hash, list, set, sorted set, stream, bitmap, HyperLogLog, geo, Bloom, Cuckoo, Count-Min Sketch, TopK, and TDigest.
- Expand typed command coverage for FerricStore data structures, probabilistic structures, server helpers, pub/sub inspection, and `FERRICSTORE.DOCTOR`.
- Add narrow management helpers for capabilities, namespace metadata, quotas, safe telemetry reads, and ACL load/whoami.
- Add opt-in topology-aware native routing with exact seed endpoint trust by default and explicit trusted-host opt-in for learned cluster endpoints.
- Route `STATE_META` Flow mutations and `FLOW.SEARCH` through `COMMAND_EXEC` for compatibility with released server images that do not support those dedicated native payloads yet.
- Add locks, CAS, rate limit, fetch-or-compute, cluster, and FerricStore admin helpers.
- Add codecs, examples, Docker Compose setup, CI, release workflow, and parity docs.
- Switch the default client transport to FerricStore native protocol on port `6388`.
- Add a Docker-backed integration test runner for the released FerricStore image.
