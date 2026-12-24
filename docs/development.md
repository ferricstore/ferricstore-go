# Developing the SDK

For people who change the SDK itself: the toolchain, the checks a change has to
pass, and the tests against real servers. The rules for a change are in
[CONTRIBUTING.md](../CONTRIBUTING.md), and the steps of a release in
[RELEASE.md](../RELEASE.md). [How the SDK is designed](design.md) says why it is
built the way it is.

## Toolchain

The module works with Go 1.24 or newer. This repository uses Go 1.26.12 for
development and releases, and gets it with mise:

```bash
brew install mise
mise trust ./mise.toml
mise exec -- go test ./...
```

## A server to try things on

```bash
docker compose up -d ferricstore
```

It listens on `127.0.0.1:6388` and runs FerricStore 0.12.19, the version the SDK is
tested with. Set `FERRICSTORE_IMAGE=quay.io/ferricstore/ferricstore:<version>` for
another one. Then run a program from [examples](../examples):

```bash
mise exec -- go run ./examples/durable_queue
mise exec -- go run ./examples/state_workflow
mise exec -- go run ./examples/fanout
mise exec -- go run ./examples/signals
mise exec -- go run ./examples/value_refs
mise exec -- go run ./examples/kv_store
mise exec -- go run ./examples/large_payloads
```

## Checks before a release

```bash
./scripts/api-compat.sh
./scripts/fuzz-smoke.sh
./scripts/stress.sh
./scripts/integration-docker.sh
./scripts/integration-security-docker.sh
./scripts/integration-cluster-docker.sh
```

- `api-compat.sh` compares the exported API with the release named in
  `.api-baseline`. A removal or an incompatible signature fails it.
- `integration-docker.sh` runs every command the SDK knows against a server. The
  security suite covers protected mode, users, TLS and client certificates. The
  cluster suite starts three nodes, and tests routing and the loss of a leader.

For a server image that should support every current command, have a missing one fail
the run:

```bash
FERRICSTORE_STRICT_COMMAND_COVERAGE=1 FERRICSTORE_IMAGE=quay.io/ferricstore/ferricstore:<version> ./scripts/integration-docker.sh
```

### Over HTTP

The same tests, as far as they do not need a lasting connection, run over HTTPS
against a server with users:

```bash
FERRICSTORE_IMAGE=quay.io/ferricstore/ferricstore:0.12.19@sha256:91364b8a9f1e20fc530154068c9a0dedbf11b2d134b92692b258feeb784eff7d \
  ./scripts/integration-http-tls.sh
```

The script makes a certificate authority for the test, and checks that a request
without a password and a forbidden `SET` of a restricted user are refused. It tells
the SDK about the server with `FERRICSTORE_USERNAME`, `FERRICSTORE_PASSWORD` and
`FERRICSTORE_CA_FILE`. Transactions, subscriptions and reconnecting are tested over
the native protocol only.

## Documentation

Everything exported has a comment that says what it is for, and every function and
every set of options shows an example. `go test .` checks both, and it compiles all
examples: those in comments, in the guides and in this repository's README.

- A comment says what the caller gets, in plain words, and what the name alone does
  not tell: the unit, the default, what happens when it is left out, what comes back
  when there is nothing.
- An example shows believable work, such as an order or a mail, in two to eight
  lines. It may use the names `ctx`, `client`, `queue`, `workflow`, `worker` and a few
  more without declaring them; `documentation_snippets_test.go` has the list.
- An `Example` function that needs a server ends with `// Prints:` and what it
  prints. One that needs no server ends with `// Output:`, and `go test` runs it.

To read the reference as others will see it:

```bash
mise exec -- go doc -all . | less
```

## Benchmarks

They are described in [benchmark.md](benchmark.md).
