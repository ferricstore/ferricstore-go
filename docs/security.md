# Security and temporary logins

Issue short-lived, least-privilege credentials for workers so no long-lived
password sits on worker machines. A worker running with a temporary login
issued with `MaxSeconds` renews its own login automatically with zero extra
configuration, then drains its held Flows cleanly when the lifetime ceiling is
reached.

Needs `ferricstore2` (`v0.2.17` or newer).

```go
package main

import (
	"context"
	"fmt"
	"log"
	"log/slog"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

func main() {
	ctx := context.Background()
	issuer := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = issuer.Close() }()

	// Issue a short-lived login scoped to one type and partition, with MAX to enable self-renewal.
	login, err := issuer.IssueTemporaryLogin(ctx, ferricstore.IssueTemporaryLoginOptions{
		TTLSeconds: 600,
		MaxSeconds: 3600,
		Name:       "mailer",
		Types:      []string{"security-mail"},
		Rules:      []string{"~acme:*", "+@worker"},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		_, _ = issuer.RevokeTemporaryLogins(ctx, ferricstore.RevokeTemporaryLoginsOptions{
			Usernames: []string{login.Username},
		})
	}()

	// Safe to log: fmt, slog, and JSON marshaling redact login.Password automatically.
	slog.Info("issued temporary login", "login", login, "self_renewable", login.CanSelfRenew())

	// Use login.Username and login.Password directly to build the worker's client.
	workerClient := ferricstore.NewClient("127.0.0.1:6388",
		ferricstore.WithNativeOptions(ferricstore.WithNativeCredentials(login.Username, login.Password)))
	defer func() { _ = workerClient.Close() }()

	if _, err := issuer.Create(ctx, ferricstore.CreateOptions{
		ID:           "security-mail-1",
		Type:         "security-mail",
		PartitionKey: "acme:1",
		Payload:      "welcome",
		Idempotent:   ferricstore.Bool(true),
	}); err != nil {
		log.Fatal(err)
	}

	worker := ferricstore.NewQueueClient(workerClient).Queue("security-mail").
		Worker("mailer-1", func(ctx context.Context, job ferricstore.FlowRecord) error {
			return nil
		}, ferricstore.WorkerOptions{PartitionKey: "acme:1"})
	result, err := worker.RunOnce(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("completed", result.Completed)
}
```

## Issuing, renewing, listing, and revoking

Grant a control-plane or autoscaler user `+acl|issue` along with the rules it is
permitted to delegate:

```go
err := client.ACLSetUser(ctx, "scaler",
	"on", ">"+password,
	"-@all", "+ping", "+@worker", "+acl|issue", "~acme:*",
)
```

- `IssueTemporaryLogin` creates a temporary ACL user with `TTLSeconds`
  (`1..604,800`), optional `MaxSeconds` (`TTLSeconds..604,800`), optional
  `Name` prefix (`1..64` ASCII `[A-Za-z0-9._-]`), optional Flow `Types` (each
  emitted as its own `TYPE` clause), and one or more ACL `Rules`.
- `RenewTemporaryLogin` extends a login's expiry. Issuers and administrators can
  renew logins they own; a self-renewable temporary login can renew itself up to
  its original TTL and `MaxSeconds` ceiling.
- `ListTemporaryLogins` lists active temporary logins (pass `nil` for your own,
  `&ListTemporaryLoginsOptions{All: true}` for all issuers, or `IssuedBy` for
  one issuer). Passwords are never returned.
- `RevokeTemporaryLogins` revokes specific `Usernames`, `All: true` for your own
  logins, or `All: true` with `IssuedBy` for another issuer's logins.
- Any member of a cluster (leader or follower) accepts `ACL ISSUE`, `ACL RENEW`,
  `ACL REVOKE`, and `ACL ISSUED`.

## Password redaction

`TemporaryLogin` implements `fmt.Stringer`, `fmt.GoStringer`, `slog.LogValuer`,
and `json.Marshaler` with value receivers so printing (`%v`, `%+v`, `%#v`),
structured logging, and JSON marshaling of either `TemporaryLogin` or
`*TemporaryLogin` always replace `Password` with `[REDACTED]`. Read
`login.Password` directly only when passing credentials into
`WithNativeCredentials` or `WithHTTPBasicAuth`.

## Zero-config worker self-renewal

`QueueWorker` (`Start` and `RunForever`), `WorkflowWorker` (`Start` and
`RunForever`), and `FlowPushSubscription` (`OpenPushSubscription`) automatically
keep self-renewable temporary logins alive in the background with no extra
configuration:

1. **Anonymous and `default` clients do nothing.** If no username is configured
   or the username is `"default"`, zero extra commands are sent and no background
   goroutine is started.
2. **Silent probe on start.** For any other username, the worker probes
   `ACL RENEW <username> TTL 604800`.
   - If the login has a `MaxExpiresAtMs` ceiling, self-renewal activates.
   - If the login has no `MAX` ceiling, or the server permanently refuses
     (`NOPERM`, `ERR no temporary login`, older `<= v0.2.16` servers, or an
     unfinalized cluster upgrade), self-renewal silently disables with zero
     errors and zero retries.
   - On transient failures (`BUSY`, `REROUTE`, `ERR flow store unavailable`, or
     connection/timeout errors), the probe retries with exponential backoff
     (`1s -> 2s -> 4s -> 8s -> 16s`, capped at `30s`).
3. **Graceful drain at `MaxExpiresAtMs` or revocation.**
   - When the server returns `ExpiresAtMs >= *MaxExpiresAtMs` (pure server-clock
     comparison), the worker immediately stops claiming new Flows, lets held
     Flows finish cleanly before the login expires, invokes `OnLoginExpiring`
     once with `Reason: "max_lifetime_reached"`, and exits cleanly.
   - If the server rejects a subsequent renewal with `NOAUTH`, `WRONGPASS`,
     `NOPERM`, or `ERR no temporary login`, the worker stops renewing, triggers
     drain, and invokes `OnLoginExpiring` once with `Reason: "revoked_or_expired"`.
   - Panics inside `OnLoginExpiring` are recovered and logged so graceful drain
     still completes.

```go
worker := queue.Worker("mailer-1", func(ctx context.Context, job ferricstore.FlowRecord) error {
	return sendEmail(ctx, job.Payload)
}, ferricstore.WorkerOptions{
	PartitionKey: "acme:1",
	OnLoginExpiring: func(event ferricstore.LoginExpiringEvent) {
		slog.Info("temporary login expiring, draining",
			"username", event.Username,
			"reason", event.Reason,
			"expires_at_ms", event.ExpiresAtMs)
	},
})
_ = worker
```

## Clock-skew handling

Workers never rely blindly on `time.Now()` when scheduling renewals or deciding
when `MaxExpiresAtMs` is reached:

- **Drain trigger:** always compares server timestamps directly
  (`ExpiresAtMs >= *MaxExpiresAtMs`).
- **Four-tier remaining-time calculation anchored to Go's monotonic clock:**
  1. Server-supplied `remaining_ms`, `server_now_ms`, or `ttl_ms` on `ACL RENEW`
     (or `server_now_ms` on native `HELLO`) if present.
  2. Live server clock calibrated from HTTP `Date` response headers (with a
     1,000 ms conservative margin) over HTTP, and millisecond-accurate
     `lease_deadline_ms - LeaseMS` whenever a worker claims a Flow — immediately
     rescheduling the pending renewal timer if renewal must run sooner.
  3. Once calibrated, all remaining-time calculations run purely on the
     monotonic clock, unaffected by NTP steps or wall-clock jumps.
  4. Before calibration on an idle native TCP worker, wall clock is used only
     when `0 < expires_at_ms - wall_now_ms <= 604,800,000`; out-of-range skew
     falls back safely to `min(10s, max(1s, max_expires_at_ms - expires_at_ms))`.
- **Jittered scheduling:** waits `remaining * [0.40, 0.60]` (half of remaining
  time with ±20% jitter), clamped to `max(100ms, min(delay, max_expires_at_ms - expires_at_ms))`.
