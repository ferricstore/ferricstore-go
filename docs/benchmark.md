# Benchmarks

Run benchmarks against `ferricstore2` (`v0.2.17`) exposing the native protocol on `127.0.0.1:6388`.

The SDK defaults are latency-first: one native connection, no hidden auto-batching, 30s request timeout, 30s TCP keepalive/idle heartbeat. High connection counts and pipeline depth are benchmark knobs, not production defaults.

## DBOS-Style Workflow Benchmark

Go version of the Python queued workflow benchmark:

```bash
$(mise which go) run ./cmd/dbos-style-benchmark \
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

Modes:

* `--transport many`: `FLOW.CREATE_MANY` and `FLOW.COMPLETE_MANY`.
* `--transport pipeline`: normal SDK calls through a buffered SDK executor.
  Commands are queued locally and flushed through `Client.Pipeline`.

The queued benchmark creates and drains live, like the current Python benchmark.
Use it to compare client/runtime overhead between Python and Go against the same
`ferricstore2` server.

For repeatable local baselines, start `ferricstore2` with a clean `--data-dir`
for each run. Reusing a long-lived benchmark directory can include retention,
projection, compaction, and WAL pressure from previous runs.

## Notes

* `--clients` means SDK clients/connections.
* `--pipeline` means commands per native protocol pipeline flush.
