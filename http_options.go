package ferricstore

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"net/textproto"
	"strings"
	"time"
)

const (
	defaultHTTPTimeout          = 30 * time.Second
	defaultHTTPMaxRequestBytes  = 1024 * 1024
	defaultHTTPMaxResponseBytes = 16 * 1024 * 1024
	defaultHTTPMaxBatchCommands = 1000
	defaultHTTPMaxConnections   = 100
)

// HTTPOption changes one setting of an [HTTPExecutor], such as its credentials
// or its limits. An invalid value is reported by the constructor.
type HTTPOption func(*httpOptions)

type httpOptions struct {
	Client           *http.Client
	Headers          http.Header
	Timeout          time.Duration
	MaxRequestBytes  int64
	MaxResponseBytes int64
	MaxBatchCommands int
	MaxConnections   int
	HTTP2            bool
	TLSConfig        *tls.Config

	bearerToken string
	username    string
	password    string
	basicSet    bool
}

func defaultHTTPOptions() httpOptions {
	return httpOptions{
		Headers:          make(http.Header),
		Timeout:          defaultHTTPTimeout,
		MaxRequestBytes:  defaultHTTPMaxRequestBytes,
		MaxResponseBytes: defaultHTTPMaxResponseBytes,
		MaxBatchCommands: defaultHTTPMaxBatchCommands,
		MaxConnections:   defaultHTTPMaxConnections,
		HTTP2:            true,
	}
}

// WithHTTPOptions sets HTTP settings for a client made by [NewClientFromURL]
// from an http:// or https:// URL. It does nothing for a native connection or
// for an executor you built yourself.
//
//	client, err := ferricstore.NewClientFromURL("https://flows.example.com",
//		ferricstore.WithHTTPOptions(
//			ferricstore.WithHTTPBearerToken(os.Getenv("FLOWS_TOKEN")),
//			ferricstore.WithHTTPTimeout(10*time.Second),
//		))
func WithHTTPOptions(opts ...HTTPOption) ClientOption {
	return func(client *Client) {
		if !client.ownsTransportConfiguration {
			return
		}
		executor, ok := client.exec.(*HTTPExecutor)
		if !ok || executor == nil {
			return
		}
		applyHTTPOptions(&executor.opts, opts...)
		executor.configure()
	}
}

// WithHTTPClient sends the requests through your own [net/http.Client], for
// example one with a proxy or with tracing. Its redirect, cookie and connection
// settings stay as they are, so [WithHTTPMaxConnections], [WithHTTP2] and
// [WithHTTPTLSConfig] do not go with it: set them on its transport.
//
//	transport := http.DefaultTransport.(*http.Transport).Clone()
//	transport.Proxy = http.ProxyFromEnvironment
//	client, err := ferricstore.NewClientFromURL("https://flows.example.com",
//		ferricstore.WithHTTPOptions(
//			ferricstore.WithHTTPClient(&http.Client{Transport: transport}),
//		))
func WithHTTPClient(client *http.Client) HTTPOption {
	return func(options *httpOptions) { options.Client = client }
}

// WithHTTPHeaders adds headers to every request, for a gateway that wants a
// tenant or a trace header. An Authorization header here cannot be combined
// with [WithHTTPBearerToken] or [WithHTTPBasicAuth].
//
//	client, err := ferricstore.NewClientFromURL("https://flows.example.com",
//		ferricstore.WithHTTPOptions(
//			ferricstore.WithHTTPHeaders(http.Header{"X-Tenant": {"acme"}}),
//		))
func WithHTTPHeaders(headers http.Header) HTTPOption {
	return func(options *httpOptions) { options.Headers = cloneHTTPHeader(headers) }
}

// WithHTTPBearerToken signs in with an "Authorization: Bearer" header. Use it
// for an endpoint behind an access gateway that hands out tokens; use
// [WithHTTPBasicAuth] for an ACL user of the server.
//
//	client, err := ferricstore.NewClientFromURL("https://flows.example.com",
//		ferricstore.WithHTTPOptions(
//			ferricstore.WithHTTPBearerToken(os.Getenv("FLOWS_TOKEN")),
//		))
func WithHTTPBearerToken(token string) HTTPOption {
	return func(options *httpOptions) { options.bearerToken = token }
}

// WithHTTPBasicAuth signs in as an ACL user of the server. An empty username
// means the user "default", and a username with a colon is an error. It needs
// an https:// URL, because each request carries the password.
//
//	client, err := ferricstore.NewClientFromURL("https://flows.example.com",
//		ferricstore.WithHTTPOptions(
//			ferricstore.WithHTTPBasicAuth("billing", os.Getenv("FERRICSTORE_PASSWORD")),
//		))
func WithHTTPBasicAuth(username, password string) HTTPOption {
	return func(options *httpOptions) {
		options.username = username
		options.password = password
		options.basicSet = true
	}
}

// WithHTTPTimeout limits one request, including the wait for a free connection.
// The default is 30 seconds, and the value must be above 0. The time that a
// blocking command asks to wait is added to it, and an indefinite wait (such as
// BlockMS of 0) disables the default timeout so only the call's context ends it.
//
//	client, err := ferricstore.NewClientFromURL("https://flows.example.com",
//		ferricstore.WithHTTPOptions(ferricstore.WithHTTPTimeout(5*time.Second)))
func WithHTTPTimeout(timeout time.Duration) HTTPOption {
	return func(options *httpOptions) { options.Timeout = timeout }
}

// WithHTTPMaxRequestBytes sets the largest request body the client sends, in
// bytes. The default is 1 MiB. A larger one fails with code "request_too_large"
// before anything is sent; raise the limit only when the server accepts such
// requests.
//
//	client, err := ferricstore.NewClientFromURL("https://flows.example.com",
//		ferricstore.WithHTTPOptions(ferricstore.WithHTTPMaxRequestBytes(4<<20)))
func WithHTTPMaxRequestBytes(limit int64) HTTPOption {
	return func(options *httpOptions) { options.MaxRequestBytes = limit }
}

// WithHTTPMaxResponseBytes sets the largest response body the client reads, in
// bytes. The default is 16 MiB, and a larger one fails with code
// "response_too_large". The command has run by then.
//
//	client, err := ferricstore.NewClientFromURL("https://flows.example.com",
//		ferricstore.WithHTTPOptions(ferricstore.WithHTTPMaxResponseBytes(64<<20)))
func WithHTTPMaxResponseBytes(limit int64) HTTPOption {
	return func(options *httpOptions) { options.MaxResponseBytes = limit }
}

// WithHTTPMaxBatchCommands sets how many commands one request may carry. The
// default is 1,000, and a longer pipeline fails with code "too_many_commands"
// before anything is sent.
//
//	client, err := ferricstore.NewClientFromURL("https://flows.example.com",
//		ferricstore.WithHTTPOptions(ferricstore.WithHTTPMaxBatchCommands(200)))
func WithHTTPMaxBatchCommands(limit int) HTTPOption {
	return func(options *httpOptions) { options.MaxBatchCommands = limit }
}

// WithHTTPMaxConnections limits the open connections to the endpoint, busy and
// idle together. The default is 100. A command waits for a free one inside its
// own timeout. A client given with [WithHTTPClient] keeps the limits of its
// transport.
//
//	client, err := ferricstore.NewClientFromURL("https://flows.example.com",
//		ferricstore.WithHTTPOptions(ferricstore.WithHTTPMaxConnections(10)))
func WithHTTPMaxConnections(limit int) HTTPOption {
	return func(options *httpOptions) { options.MaxConnections = limit }
}

// WithHTTP2 allows or forbids HTTP/2, which is allowed by default and used when
// the endpoint offers it. Turn it off for a proxy that handles it badly;
// requests then use HTTP/1.1.
//
//	client, err := ferricstore.NewClientFromURL("https://flows.example.com",
//		ferricstore.WithHTTPOptions(ferricstore.WithHTTP2(false)))
func WithHTTP2(enabled bool) HTTPOption {
	return func(options *httpOptions) { options.HTTP2 = enabled }
}

// WithHTTPTLSConfig sets the certificates for an https:// URL: a private
// certificate authority, or a client certificate. Do not change the config
// afterwards. It cannot be combined with [WithHTTPClient].
//
//	certificate, err := tls.LoadX509KeyPair("client.pem", "client-key.pem")
//	if err != nil {
//		return err
//	}
//	client, err := ferricstore.NewClientFromURL("https://flows.example.com",
//		ferricstore.WithHTTPOptions(ferricstore.WithHTTPTLSConfig(&tls.Config{
//			Certificates: []tls.Certificate{certificate},
//			MinVersion:   tls.VersionTLS12,
//		})))
func WithHTTPTLSConfig(config *tls.Config) HTTPOption {
	return func(options *httpOptions) { options.TLSConfig = config }
}

func applyHTTPOptions(options *httpOptions, opts ...HTTPOption) {
	for _, option := range opts {
		if option != nil {
			option(options)
		}
	}
}

func validateHTTPOptions(options httpOptions, secure bool) error {
	if options.Timeout <= 0 {
		return errors.New("ferricstore HTTP timeout must be positive")
	}
	if options.MaxRequestBytes <= 0 || options.MaxResponseBytes <= 0 {
		return errors.New("ferricstore HTTP request and response byte limits must be positive")
	}
	if options.MaxBatchCommands <= 0 {
		return errors.New("ferricstore HTTP max batch commands must be positive")
	}
	if options.MaxConnections <= 0 {
		return errors.New("ferricstore HTTP max connections must be positive")
	}
	if err := validateHTTPHeaders(options.Headers); err != nil {
		return err
	}
	hasAuthorization := hasHTTPHeaderValue(options.Headers, "Authorization")
	if options.bearerToken != "" {
		if options.basicSet || hasAuthorization {
			return errors.New("ferricstore HTTP credentials are mutually exclusive")
		}
		if containsHTTPNewline(options.bearerToken) {
			return errors.New("ferricstore HTTP bearer token cannot contain newlines")
		}
	}
	if options.basicSet {
		if !secure {
			return errors.New("ferricstore HTTP Basic credentials require an https:// URL")
		}
		if hasAuthorization || options.bearerToken != "" {
			return errors.New("ferricstore HTTP credentials are mutually exclusive")
		}
		username := options.username
		if username == "" {
			username = "default"
		}
		if strings.Contains(username, ":") {
			return errors.New("ferricstore HTTP Basic username cannot contain ':'")
		}
		if containsHTTPNewline(username) || containsHTTPNewline(options.password) {
			return errors.New("ferricstore HTTP Basic credentials cannot contain newlines")
		}
	}
	if options.Client != nil && options.TLSConfig != nil {
		return errors.New("ferricstore HTTP custom client and TLS config are mutually exclusive")
	}
	return nil
}

func validateHTTPHeaders(headers http.Header) error {
	for name, values := range headers {
		if name == "" || textproto.CanonicalMIMEHeaderKey(name) == "" || containsHTTPNewline(name) {
			return fmt.Errorf("ferricstore HTTP header name %q is invalid", name)
		}
		for _, value := range values {
			if containsHTTPNewline(value) {
				return fmt.Errorf("ferricstore HTTP header %q contains a newline", name)
			}
		}
	}
	return nil
}

func containsHTTPNewline(value string) bool {
	return strings.ContainsAny(value, "\r\n")
}

func hasHTTPHeaderValue(headers http.Header, name string) bool {
	for headerName, values := range headers {
		if !strings.EqualFold(headerName, name) {
			continue
		}
		for _, value := range values {
			if value != "" {
				return true
			}
		}
	}
	return false
}

func cloneHTTPHeader(header http.Header) http.Header {
	if header == nil {
		return make(http.Header)
	}
	return header.Clone()
}
