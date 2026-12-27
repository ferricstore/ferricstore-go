# Contributing

## Requirements

- Go 1.24 or newer; the security-patched dev toolchain is pinned by `mise.toml`
- `curl`, `openssl`, and `python3` for local `ferricstore2` integration scripts (or set `FERRICSTORE_BINARY` to a local `ferricstore2` `v0.2.15` binary)

```bash
brew install mise
mise trust ./mise.toml
mise exec -- go test ./...
```

## Development

Start a local `ferricstore2` server on `127.0.0.1:6388`:

```bash
"$(./scripts/ensure-ferricstore2.sh)" --data-dir ./flows --host 127.0.0.1 --port 6388 --protected-mode false
```

Run unit tests:

```bash
mise exec -- go test ./...
```

Run examples:

```bash
mise exec -- go run ./examples/durable_queue
mise exec -- go run ./examples/state_workflow
```

Run formatting and the local correctness checks before sending a change:

```bash
mise exec -- gofmt -w .
mise exec -- go mod tidy
mise exec -- go vet ./...
mise exec -- go test ./...
mise exec -- go test -race ./...
./scripts/api-compat.sh
./scripts/fuzz-smoke.sh
./scripts/stress.sh
./scripts/integration.sh
./scripts/integration-security.sh
./scripts/integration-cluster.sh
./scripts/integration-http-tls.sh
```

The integration suites run directly against the pinned Rust `ferricstore2` `v0.2.15` binary (downloaded and SHA-256 verified by `scripts/ensure-ferricstore2.sh`, or provided via `FERRICSTORE_BINARY`) and respectively cover the native workflow command surface, protected mode/ACL/TLS/mTLS, 3-node static cluster routing/failover, and TLS HTTP/1.1. `scripts/api-compat.sh` compares exported declarations with the tag stored in `.api-baseline`; update that file only after publishing the new compatibility baseline.

## API Guidelines

- Prefer typed helpers for stable FerricFlow commands.
- Keep `Client.Command` as the escape hatch for commands that do not have polished typed helpers yet.
- Do not add another persistence layer; `ferricstore2` is the durable backend.
- Keep worker helpers explicit about state transitions and error policy.
- Add a failing test first for every bug fix, including command shape, response decoding, cancellation, and ownership behavior where relevant.
- Keep production Go files at or below 525 lines of code, not counting comments and blank lines, by splitting responsibilities.

## Compatibility

This module follows semantic versioning once tagged. Breaking changes should wait for a major version bump unless the API has not been released yet.
