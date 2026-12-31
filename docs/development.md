# Developing the SDK

For people who change the SDK itself: the toolchain, the checks a change has to
pass, and the tests against real `ferricstore2` nodes. The rules for a change are
in [CONTRIBUTING.md](../CONTRIBUTING.md), and the steps of a release in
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
"$(./scripts/ensure-ferricstore2.sh)" --data-dir ./flows --host 127.0.0.1 --port 6388 --protected-mode false
```

`scripts/ensure-ferricstore2.sh` uses `FERRICSTORE_BINARY` if set, or downloads
and SHA-256 verifies the pinned Rust `ferricstore2` `v0.2.18` binary into your
cache directory. It listens on `127.0.0.1:6388`. Then run a program from
[examples](../examples):

```bash
mise exec -- go run ./examples/durable_queue
mise exec -- go run ./examples/state_workflow
mise exec -- go run ./examples/fanout
mise exec -- go run ./examples/signals
mise exec -- go run ./examples/value_refs
mise exec -- go run ./examples/large_payloads
```

## Checks before a release

```bash
./scripts/api-compat.sh
./scripts/fuzz-smoke.sh
./scripts/stress.sh
./scripts/integration.sh
./scripts/integration-security.sh
./scripts/integration-cluster.sh
./scripts/integration-http-tls.sh
```

- `api-compat.sh` compares the exported API with the release named in
  `.api-baseline`. A removal or an incompatible signature fails it.
- `integration.sh` starts `ferricstore2` `v0.2.18` natively and runs the full
  workflow command surface with `FERRICSTORE_STRICT_COMMAND_COVERAGE=1`.
- `integration-security.sh` covers protected mode, ACL persistence and key/command
  enforcement, TLS, and mTLS.
- `integration-cluster.sh` starts a 3-node static `ferricstore2` cluster and
  tests topology routing, quorum writes with a paused follower, and leader
  failover.

To test against a locally built `ferricstore2` binary:

```bash
FERRICSTORE_BINARY=/path/to/ferricstore2 ./scripts/integration.sh
```

### Over HTTP

The same workflow tests, as far as they do not need a lasting connection, run
over TLS HTTP/1.1 against `ferricstore2` with ACL users:

```bash
./scripts/integration-http-tls.sh
```

The script makes a certificate authority for the test, bootstraps ACL users over
HTTPS, and checks that a request without a password and a forbidden `FLOW.CREATE`
of a restricted user are refused with `401` and `noperm`. It tells the SDK about
the server with `FERRICSTORE_USERNAME`, `FERRICSTORE_PASSWORD` and
`FERRICSTORE_CA_FILE`. Push subscriptions and native socket reconnects are tested
over the native protocol only.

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
