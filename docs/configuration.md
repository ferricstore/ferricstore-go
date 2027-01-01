# Connections and configuration

How your program reaches the server, signs in, and turns its values into bytes.
The defaults suit a server on the same network. Come here for TLS and passwords,
for a network that lets only HTTP through, for a cluster, or when a web request
must get its answer in time.

```go
package main

import (
	"cmp"
	"context"
	"fmt"
	"log"
	"os"
	"time"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

func main() {
	// On a laptop the default; in production ferrics://flows.internal:6389.
	address := cmp.Or(os.Getenv("FERRICSTORE_URL"), "ferric://127.0.0.1:6388")
	options := []ferricstore.NativeOption{
		ferricstore.WithNativeClientName("orders-api"), // what an operator sees
		ferricstore.WithNativeTimeout(5 * time.Second),
	}
	if password := os.Getenv("FERRICSTORE_PASSWORD"); password != "" {
		user := os.Getenv("FERRICSTORE_USERNAME") // empty means "default"
		options = append(options, ferricstore.WithNativeCredentials(user, password))
	}
	client, err := ferricstore.NewClientFromURL(address,
		ferricstore.WithCodec(ferricstore.JSONCodec{}),
		ferricstore.WithNativeOptions(options...))
	if err != nil {
		log.Fatal(err) // the address makes no sense
	}
	defer func() { _ = client.Close() }()

	answer, err := client.Ping(context.Background()) // the first command connects
	if err != nil {
		log.Fatal("no server at this address, or a wrong password: ", err)
	}
	fmt.Println(answer)
}
```

Create one client when the program starts, share it between all goroutines, and
close it at the end. It holds one connection, on which many requests run at the
same time, so there is no pool to set up.

## Which address

| Address | What it is | Use it |
|---|---|---|
| `ferric://host:6388` | the native protocol over TCP | inside your own network. It is the quickest, and everything works over it |
| `ferrics://host:6389` | the same with TLS | when the network is shared, and always with a password |
| `http://host:port`, `https://host:port` | one HTTP request for each command | from a cloud function, or where only HTTP gets through ([below](#http)) |

`NewClient("host:port")` is `ferric://` without the word. A URL can also hold
`user:password@` before the host and `?timeout=5s` at the end. Leave passwords out
of URLs in production: URLs end up in logs, in the shell's history and in lists of
processes. Give them as above, or with `WithHTTPBasicAuth`.

The client does not connect before the first command, so a wrong password is the
error of that command.

## Defaults

- one connection for each client, over which many commands run at once;
- 30 seconds for a command, unless its context ends sooner. The time a blocking
  command asks to wait comes on top, and an indefinite wait (`BlockMS` of `0`, or
  `0` on blocking list/stream reads) disables the default timeout so only your
  context ends it;
- a sign of life every 30 seconds when nothing else is sent;
- one more try when a connection cannot be opened;
- no batching that you did not ask for;
- workers that take 10 jobs at a time, run 1 at a time, and hold each for 30
  seconds.

## The native connection

| Option | Change it when | Default |
|---|---|---|
| `WithNativeCredentials` | the server has [users](https://pkg.go.dev/github.com/ferricstore/ferricstore-go#Client.ACLSetUser) | not signed in |
| `WithNativeTLS` | the certificate is from your own authority, or the server asks for one of yours | certificates of the system, with `ferrics://` |
| `WithNativeTimeout` | a caller waits, and should be told no in time | 30 s |
| `WithNativeClientName` | always, in production | `ferricstore-go` |
| `WithNativeHeartbeat` | a firewall or a load balancer closes quiet connections sooner than that | 30 s, 30 s |
| `WithNativeReconnect` | the program should wait out a restart of the server | 1 more try |
| `WithNativeGoAwayDrainTimeout` | a request may block longer than that while the server restarts | 30 s |
| `WithNativeLanes` | many goroutines send, and profiles show that they wait for each other | 8 |
| `WithNativeMaxQueuedRequests` | an overloaded program should fail soon and not fill its memory | 65,536 |
| `WithNativeMaxResponseBytes` | one answer is larger than that | 64 MiB |

These options go into `WithNativeOptions` of a client that opens its own
connection. If you build a `NewNativeExecutor` yourself, give them to that; the
client does not change an executor that is yours.

### TLS with your own authority

```go
authority, err := os.ReadFile("/etc/ferricstore/ca.pem")
if err != nil {
	return err
}
roots := x509.NewCertPool()
if !roots.AppendCertsFromPEM(authority) {
	return errors.New("ca.pem holds no certificate")
}
client := ferricstore.NewClient("flows.internal:6389", ferricstore.WithNativeOptions(
	ferricstore.WithNativeTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}),
	ferricstore.WithNativeCredentials("orders-api", password),
))
defer client.Close()
```

For a server that asks for a client's certificate, add it as `Certificates` of the
same `tls.Config`.

### When the connection breaks

The next command opens a new one. A command is sent again only when that cannot do
the work twice: when the connection could not be opened, or when the server
answered `busy` or `reroute` and said both that it can work later and that nothing
of it ran. Then it is sent once more, after the wait the server asked for. In every
other case you get the error, because the first one may have run;
[Is it safe to send again?](retries.md#is-it-safe-to-send-again) says what to do.

To decide about every try yourself:

```go
client := ferricstore.NewClient("127.0.0.1:6388",
	ferricstore.WithNativeOptions(ferricstore.WithNativeReconnect(0)))
defer client.Close()
```

## HTTP

A cloud function may often not hold a connection open, and some networks let only
HTTP through. The same client then sends each command as a request:

```go
client, err := ferricstore.NewClientFromURL("https://flows.example.com",
	ferricstore.WithHTTPOptions(
		ferricstore.WithHTTPBasicAuth("orders-api", password),
		ferricstore.WithHTTPTimeout(10*time.Second),
	))
if err != nil {
	return err
}
defer client.Close()
```

It needs `ferricstore2` started with `--http-enabled true` (and
`--http-tls-enabled true` for HTTPS). `ferricstore2` serves HTTP/1.1.

| Option | Change it when | Default |
|---|---|---|
| `WithHTTPBasicAuth` | the server has users. Only over `https://` | not signed in |
| `WithHTTPBearerToken` | a gateway in front hands out tokens | none |
| `WithHTTPHeaders` | a gateway wants a header of its own | none |
| `WithHTTPTimeout` | a caller waits, and should be told no in time | 30 s |
| `WithHTTPMaxConnections` | the endpoint allows fewer | 100 |
| `WithHTTPMaxRequestBytes` | payloads are larger, and the server takes them | 1 MiB |
| `WithHTTPMaxResponseBytes` | one answer is larger | 16 MiB |
| `WithHTTPMaxBatchCommands` | the server takes fewer or more commands in a request | 1,000 |
| `WithHTTP2` | a proxy handles HTTP/2 badly | on |
| `WithHTTPTLSConfig` | the certificate is from your own authority | certificates of the system |
| `WithHTTPClient` | you need a proxy, or tracing | a client of the SDK |

What differs from a native connection:

- What needs a connection that stays open is refused before anything is sent, with
  `ErrHTTPConnectionAffineCommand`: transactions, Pub/Sub and events,
  [push](push.md), `AUTH` and `CLIENT`.
- A `Pipeline` is one request, with an answer or an error for each command.
- A command that waits, such as a claim with `BlockMS`, is one long request. Your
  timeout grows by that wait (or is disabled when `BlockMS` is `0`, leaving your
  context in charge); a gateway in between may still cut it off.
- Connections are kept open and used again.

**Redirects.** The client follows a redirect, and sends the password, the headers
you added and the referrer only to exactly the same scheme, host and port. Any
other place gets the request without them, also `https://` of the same host. A
redirect that would send the body again to another place is refused, and so is one
with a password in its address. Errors about redirects name no path and no query,
so nothing secret gets into a log. With `WithHTTPClient` these rules are not used:
the redirects, cookies and limits of your client are.

## A cluster

A FerricStore cluster splits its keys among several machines. This client learns
which machine has what, sends each command there, and follows when that changes:

```go
client, err := ferricstore.NewTopologyClientFromURLs(
	[]string{"ferrics://node-a.internal:6389", "ferrics://node-b.internal:6389"},
	ferricstore.WithTopologyTrustedHosts("node-c.internal"),
	ferricstore.WithTopologyNativeOptions(ferricstore.WithNativeCredentials("orders-api", password)),
	ferricstore.WithTopologyClientOptions(ferricstore.WithCodec(ferricstore.JSONCodec{})),
)
if err != nil {
	return err
}
defer client.Close()
```

- One address is enough, but with two the program starts while one machine is down.
- The client connects only to machines you named, so that no server can send your
  password somewhere else. Name the others with `WithTopologyTrustedHosts`.
- All addresses are `ferric://`, or all are `ferrics://`; that also holds for the
  machines the client learns about.
- For a command the SDK does not know, say which key it is about:

```go
answer, err := client.CommandForKey(ctx, "tenant:42", "MODULE.CUSTOM", "argument")
if err != nil {
	return err
}
fmt.Println(answer)
```

## Codecs

A codec turns payloads, results, values and stored data into bytes and back.

| Codec | Takes | Gives back |
|---|---|---|
| `RawCodec`, the default | strings and bytes | bytes |
| `StringCodec` | text; anything else as it is printed | text |
| `JSONCodec` | maps, lists, structs | maps, lists, text, and every number as `float64` |

Everybody who reads the same data needs the same codec. For another format, write
the two methods of `Codec`. The client calls it from one goroutine at a time and
copies what it returns, so your codec need not be safe for more. If a profile shows
that calls wait for each other, install it with `WithConcurrentCodec`; it must then
allow calls at the same time and must not use a returned buffer again.

## Many small commands

Each command costs a trip to the server and back. Three ways to share one trip, the
simplest first:

- Methods for many items: `EnqueueMany`, `CompleteMany` and others.
- `Pipeline`, for commands you have together. They run in order, and one that fails
  does not stop the others.

```go
answers, err := client.Pipeline(ctx, [][]any{
	{"FLOW.GET", "order-1041", "PARTITION", "tenant-a"},
	{"FLOW.GET", "order-1042", "PARTITION", "tenant-a"},
})
if err != nil {
	return err
}
fmt.Println("read", len(answers), "flows")
```

- `NewAutoBatchClient`, for many goroutines that each send one small command. It
  collects what arrives within `FlushInterval` and sends it together:

```go
client := ferricstore.NewAutoBatchClient("127.0.0.1:6388", ferricstore.AutoBatchOptions{
	MaxSize:       100,
	FlushInterval: time.Millisecond,
})
defer client.Close()
```

A command that arrives alone waits for the whole interval, so do not use it where
one answer must come quickly. A command whose context ends before the batch is sent
is left out; later, the context only ends your waiting, and the command may still
run.

An import that knows itself when a batch is complete can collect with
`NewBufferedExecutor` and send with `Flush`. It holds at most 4,096 commands and 16
MiB, and then answers `ErrBufferedCapacity`; `NewBufferedExecutorWithOptions` sets
other limits.

## Any other command

`Command` sends any command by its name and gives you the plain answer:

```go
answer, err := client.Command(ctx, "PING")
if err != nil {
	return err
}
fmt.Println(answer)
```

## Short-lived passwords from the FerricStore Platform

For a cluster that the FerricStore Platform runs, a service keeps a token of the
Platform and trades it for a password that is good for a few minutes, so there is
no lasting password to lose:

```go
broker, err := ferricstore.NewPlatformCredentialBroker("https://platform.example.com", nil)
if err != nil {
	return err
}
client, credential, err := broker.NewClient(ctx, token, ferricstore.PlatformCredentialRequest{
	Organization: "acme",
	ClusterID:    "018f20dc-7c39-7f16-9fa8-7e807f9a0f48",
	TTL:          15 * time.Minute,
})
if err != nil {
	return err
}
defer client.Close()
fmt.Println("make a new client before", credential.ExpiresAt)
```

The token starts with `fsp_user_` for a person or `fsp_sa_` for a service. It goes
to the Platform only, over HTTPS, and never to the cluster. The password lasts from
one minute to one hour; after that the cluster refuses it, also on a connection
that is already open.

## Temporary logins

Issue short-lived, scoped ACL logins directly on `ferricstore2` (`v0.2.17` or
newer) with `IssueTemporaryLogin`, `RenewTemporaryLogin`, `ListTemporaryLogins`,
and `RevokeTemporaryLogins`. Workers using a self-renewable login (`MaxSeconds`
set) automatically renew it in the background and drain cleanly at the lifetime
ceiling. See [Security and temporary logins](security.md).

## Versions

Go SDK 0.24.0 targets `ferricstore2` v0.2.18, which supports the complete
workflow surface:

| Feature | Minimum `ferricstore2` |
|---|---|
| [Preferred states and worker pools](queues.md#preferred-states-and-worker-pools), [S3 Flow archiving](archive.md) | `v0.2.18` (recommended) |
| Temporary logins (`ACL ISSUE` / `RENEW` / `REVOKE` / `ISSUED`) and worker self-renewal | `v0.2.17` |
| Flows, schedules, governance, FQL queries, HTTP/1.1, rewind reasons, forks, `MaxRunning` | `v0.2.15` |
| `CompleteAndClaim` as one command, [push](push.md) | `v0.2.2` |
| `Release`, `Drain` | `v0.2.11` |
| [preferred partitions](queues.md#taking-some-work-first) | `v0.2.12` |
