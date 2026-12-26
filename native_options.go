package ferricstore

import (
	"crypto/tls"
	"net"
	"time"
)

// NativeOptions holds the settings of a native connection. You normally change
// it through the With functions, such as [WithNativeTimeout]; write a
// [NativeOption] of your own to set several fields at once, or one that has no
// function:
//
//	quickToFail := func(o *ferricstore.NativeOptions) {
//		o.Timeout = 2 * time.Second
//		o.Dialer = &net.Dialer{Timeout: 500 * time.Millisecond}
//		o.ReconnectMaxRetries = 0
//	}
//	client := ferricstore.NewClient("127.0.0.1:6388",
//		ferricstore.WithNativeOptions(quickToFail))
type NativeOptions struct {
	// Addr is the "host:port" to connect to; the constructor sets it.
	Addr string
	// Username is the ACL user to sign in as. With a password and no name, the
	// server uses the user "default".
	Username string
	// Password is the password of that user; empty means the client does not
	// sign in.
	Password string
	// TLS turns on encryption, and moves the default port from 6388 to 6389.
	TLS bool
	// TLSConfig holds the certificates and server name to use with TLS; nil
	// trusts the certificate authorities of the system.
	TLSConfig *tls.Config
	// ClientName is the name that operators see in the server's list of
	// clients. The default is "ferricstore-go".
	ClientName string
	// Timeout limits each command, including the wait for a free slot on the
	// connection. The default is 30 seconds and 0 means no limit. A context
	// with an earlier deadline ends a command sooner.
	Timeout time.Duration
	// Dialer opens the TCP connection. The default gives up after 30 seconds
	// and sends TCP keep-alives every 30 seconds.
	Dialer *net.Dialer
	// HeartbeatInterval is how long the connection may be idle before the
	// client checks that the server is still there. The default is 30 seconds,
	// and 0 turns the check off.
	HeartbeatInterval time.Duration
	// HeartbeatTimeout is how long that check may take before the connection
	// counts as dead. The default is 30 seconds.
	HeartbeatTimeout time.Duration
	// GoAwayDrainTimeout is how long running requests may finish on an old
	// connection after the server asked the client to leave it. The default is
	// 30 seconds.
	GoAwayDrainTimeout time.Duration
	// ReconnectMaxRetries is how often a failed connection attempt is repeated
	// before the command fails. The default is 1, and 0 means one attempt only.
	ReconnectMaxRetries int
	// ProtocolLanes is how many independent request queues share the
	// connection, so that one slow command does not hold up the rest. The
	// default is 8, and the server may allow fewer.
	ProtocolLanes uint32
	// MaxQueuedRequests is how many requests may wait in this process for a
	// free slot on the connection. The default is 65,536; with 0 a request
	// fails instead of waiting.
	MaxQueuedRequests int
	// MaxResponseBytes is the largest reply the client accepts, in bytes. The
	// default is 64 MiB, and the server may set a lower limit.
	MaxResponseBytes   int
	eventSubscription  *nativeEventSubscription
	pubSubBatchCodec   bool
	addressInput       string
	addressUsesDefault bool
	credentialsSet     bool
}

type nativeEventSubscription struct {
	events  []string
	handler func(nativeServerEvent)
}

// NativeOption changes one or more settings of a native connection. Functions
// such as [WithNativeCredentials] and [WithNativeTLS] make them; pass them to
// [WithNativeOptions] or [NewNativeExecutor]. They apply in the order given.
type NativeOption func(*NativeOptions)

// WithNativeCredentials signs in with an ACL user of the server on every
// connection. An empty username means the user "default". Use TLS with it,
// because the password travels over the connection.
//
//	client := ferricstore.NewClient("flows.internal:6389", ferricstore.WithNativeOptions(
//		ferricstore.WithNativeTLS(nil),
//		ferricstore.WithNativeCredentials("billing", os.Getenv("FERRICSTORE_PASSWORD")),
//	))
//
// A wrong password shows up as the error of the first command.
func WithNativeCredentials(username, password string) NativeOption {
	return func(opts *NativeOptions) {
		opts.Username = username
		opts.Password = password
		opts.credentialsSet = true
	}
}

// WithNativeTLS encrypts the connection, and moves the default port from 6388
// to 6389. A nil config checks the server against the certificate authorities
// of the system. Pass a config for a private authority, or for a client
// certificate when the server asks for one:
//
//	caPEM, err := os.ReadFile("/etc/ferricstore/ca.pem")
//	if err != nil {
//		return err
//	}
//	roots := x509.NewCertPool()
//	if !roots.AppendCertsFromPEM(caPEM) {
//		return errors.New("no certificate in ca.pem")
//	}
//	client := ferricstore.NewClient("flows.internal:6389", ferricstore.WithNativeOptions(
//		ferricstore.WithNativeTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}),
//	))
//
// Do not change the config afterwards.
func WithNativeTLS(config *tls.Config) NativeOption {
	return func(opts *NativeOptions) {
		opts.TLS = true
		opts.TLSConfig = config
	}
}

// WithNativeTimeout limits how long one command may take, and how long
// connecting may take. The default is 30 seconds; 0 or less means no limit, and
// then only the context of each call ends it. The time that a blocking command
// asks to wait is added to the limit, and an indefinite wait (such as BlockMS
// of 0) disables the default timeout so only the call's context ends it.
//
//	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithNativeOptions(
//		ferricstore.WithNativeTimeout(3*time.Second), // answer a web request in time
//	))
//
// A command that times out may still have run on the server: see
// [RequestDelivery].
func WithNativeTimeout(timeout time.Duration) NativeOption {
	return func(opts *NativeOptions) {
		if timeout < 0 {
			timeout = 0
		}
		opts.Timeout = timeout
		if opts.Dialer == nil {
			opts.Dialer = &net.Dialer{}
		}
		opts.Dialer.Timeout = timeout
	}
}

// WithNativeClientName sets the name that operators see for this connection in
// the server's list of clients. Use the name of the service instead of the
// default "ferricstore-go".
//
//	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithNativeOptions(
//		ferricstore.WithNativeClientName("billing-worker"),
//	))
func WithNativeClientName(name string) NativeOption {
	return func(opts *NativeOptions) {
		opts.ClientName = name
	}
}

// WithNativeHeartbeat sets how an idle connection is checked: after interval
// without traffic the client asks the server for a sign of life, and drops the
// connection when none comes within timeout. Both are 30 seconds by default.
// Shorten interval below the idle limit of a load balancer or firewall in
// between; an interval of 0 turns the check off.
//
//	client := ferricstore.NewClient("flows.internal:6388", ferricstore.WithNativeOptions(
//		ferricstore.WithNativeHeartbeat(10*time.Second, 5*time.Second),
//	))
func WithNativeHeartbeat(interval, timeout time.Duration) NativeOption {
	return func(opts *NativeOptions) {
		opts.HeartbeatInterval = interval
		opts.HeartbeatTimeout = timeout
	}
}

// WithNativeReconnect sets how often a failed connection attempt is repeated
// before the command that needed it fails. The default is 1; a negative number
// counts as 0. It never repeats a command that may already have reached the
// server.
//
//	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithNativeOptions(
//		ferricstore.WithNativeReconnect(5), // ride out a restart of the server
//	))
func WithNativeReconnect(maxRetries int) NativeOption {
	return func(opts *NativeOptions) {
		if maxRetries < 0 {
			maxRetries = 0
		}
		opts.ReconnectMaxRetries = maxRetries
	}
}

// WithNativeGoAwayDrainTimeout limits how long running requests may finish on
// an old connection after the server asked clients to move to a new one, which
// it does before it shuts down. The default is 30 seconds. Raise it when one
// request may block for longer, such as a claim that waits for work.
//
//	client := ferricstore.NewClient("flows.internal:6388", ferricstore.WithNativeOptions(
//		ferricstore.WithNativeGoAwayDrainTimeout(time.Minute),
//	))
func WithNativeGoAwayDrainTimeout(timeout time.Duration) NativeOption {
	return func(opts *NativeOptions) {
		if timeout <= 0 {
			timeout = nativeDefaultGoAwayDrainTimeout
		}
		opts.GoAwayDrainTimeout = timeout
	}
}

// WithNativeLanes sets how many independent request queues share the
// connection. More lanes let more commands run side by side; the default is 8,
// 0 counts as 1, and the server may allow fewer than you ask for.
//
//	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithNativeOptions(
//		ferricstore.WithNativeLanes(32), // many small commands from many goroutines
//	))
func WithNativeLanes(lanes uint32) NativeOption {
	return func(opts *NativeOptions) {
		if lanes == 0 {
			lanes = 1
		}
		opts.ProtocolLanes = lanes
	}
}

// WithNativeMaxQueuedRequests limits how many requests may wait in this process
// for a free slot on the connection. The default is 65,536. A lower limit makes
// an overloaded process fail fast instead of using memory; with 0 a request
// fails when no slot is free.
//
//	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithNativeOptions(
//		ferricstore.WithNativeMaxQueuedRequests(1_000),
//	))
func WithNativeMaxQueuedRequests(limit int) NativeOption {
	return func(opts *NativeOptions) {
		if limit < 0 {
			limit = 0
		}
		opts.MaxQueuedRequests = limit
	}
}

// WithNativeMaxResponseBytes sets the largest reply the client accepts, counted
// after its parts are put together. The default is 64 MiB. A larger reply fails
// the command, so raise the limit only for a program that really reads such
// values, and lower it on a small machine.
//
//	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithNativeOptions(
//		ferricstore.WithNativeMaxResponseBytes(8<<20), // 8 MiB
//	))
func WithNativeMaxResponseBytes(limit int) NativeOption {
	return func(opts *NativeOptions) {
		if limit <= 0 {
			limit = nativeDefaultResponseBytes
		}
		opts.MaxResponseBytes = limit
	}
}

func withNativeEventSubscription(events []string, handler func(nativeServerEvent)) NativeOption {
	return func(opts *NativeOptions) {
		opts.eventSubscription = &nativeEventSubscription{
			events:  append([]string(nil), events...),
			handler: handler,
		}
	}
}

func nativeStartupEvents(options NativeOptions) []string {
	if options.eventSubscription == nil {
		return nil
	}
	return append([]string(nil), options.eventSubscription.events...)
}

func nativeConfiguredEventHandler(subscription *nativeEventSubscription) func(nativeServerEvent) {
	if subscription == nil {
		return nil
	}
	return subscription.handler
}
