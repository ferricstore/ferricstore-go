package ferricstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
)

const (
	minTemporaryLoginTTLSeconds int64 = 1
	maxTemporaryLoginTTLSeconds int64 = 604_800
	maxTemporaryLoginTTLMs      int64 = maxTemporaryLoginTTLSeconds * 1_000
	maxTemporaryLoginNameBytes        = 64
	maxTemporaryLoginTypeBytes        = 128
	redactedPasswordValue             = "[REDACTED]"
)

// TemporaryLogin is a short-lived ACL login created by [Client.IssueTemporaryLogin].
// Pass Username and Password directly to [WithNativeCredentials] or
// [WithHTTPBasicAuth]. Formatting with fmt, structured logging with log/slog,
// and JSON marshaling always replace Password with a redacted placeholder so
// secrets are not leaked to logs or error messages.
//
//	login, err := client.IssueTemporaryLogin(ctx, ferricstore.IssueTemporaryLoginOptions{
//		TTLSeconds: 600,
//		MaxSeconds: 3600,
//		Name:       "mailer",
//		Types:      []string{"mail"},
//		Rules:      []string{"~acme:*", "+@worker"},
//	})
//	if err != nil {
//		return err
//	}
//	slog.Info("issued worker login", "login", login, "self_renewable", login.CanSelfRenew())
//	workerClient := ferricstore.NewClient("127.0.0.1:6388",
//		ferricstore.WithNativeOptions(ferricstore.WithNativeCredentials(login.Username, login.Password)))
//	defer workerClient.Close()
type TemporaryLogin struct {
	// Username is the server-assigned temporary ACL username, such as
	// "mailer.0uxp6QdeVAieDIQC-tPR".
	Username string
	// Password is the generated secret password for authenticating as Username.
	// Read this field directly when building a client; fmt, slog, and JSON
	// output redact it automatically.
	Password string
	// ExpiresAtMs is the server timestamp when this login expires unless renewed,
	// in milliseconds since the Unix epoch.
	ExpiresAtMs int64
	// MaxExpiresAtMs is the hard lifetime ceiling from the server in milliseconds
	// since the Unix epoch when issued with MaxSeconds, or nil if self-renewal is
	// not enabled.
	MaxExpiresAtMs *int64
}

// CanSelfRenew reports whether this temporary login was issued with a MAX
// ceiling and can therefore renew itself with [Client.RenewTemporaryLogin].
//
//	login, err := client.IssueTemporaryLogin(ctx, ferricstore.IssueTemporaryLoginOptions{
//		TTLSeconds: 300,
//		MaxSeconds: 3600,
//		Rules:      []string{"~acme:*", "+@worker"},
//	})
//	if err != nil {
//		return err
//	}
//	fmt.Println("can self-renew:", login.CanSelfRenew())
func (l TemporaryLogin) CanSelfRenew() bool {
	return l.MaxExpiresAtMs != nil
}

// String formats the temporary login with its password redacted so fmt.Sprint,
// fmt.Printf, and error text never leak the secret.
//
//	login := ferricstore.TemporaryLogin{Username: "mailer.1", Password: "secret", ExpiresAtMs: 1000}
//	fmt.Println(login.String())
func (l TemporaryLogin) String() string {
	return fmt.Sprintf(
		"TemporaryLogin{Username:%q Password:%s ExpiresAtMs:%d MaxExpiresAtMs:%s}",
		l.Username, redactedPasswordValue, l.ExpiresAtMs, formatOptionalInt64(l.MaxExpiresAtMs),
	)
}

// GoString formats the temporary login for %#v verbs with its password redacted
// so debug dumps never leak the secret.
//
//	login := ferricstore.TemporaryLogin{Username: "mailer.1", Password: "secret", ExpiresAtMs: 1000}
//	fmt.Printf("%#v\n", login)
func (l TemporaryLogin) GoString() string {
	return fmt.Sprintf(
		"ferricstore.TemporaryLogin{Username:%q, Password:%q, ExpiresAtMs:%d, MaxExpiresAtMs:%s}",
		l.Username, redactedPasswordValue, l.ExpiresAtMs, formatOptionalInt64(l.MaxExpiresAtMs),
	)
}

// LogValue implements log/slog.LogValuer with its password redacted so
// structured logs never leak the secret.
//
//	login := ferricstore.TemporaryLogin{Username: "mailer.1", Password: "secret", ExpiresAtMs: 1000}
//	slog.Info("issued temporary login", "login", login)
func (l TemporaryLogin) LogValue() slog.Value {
	var maxAttr slog.Attr
	if l.MaxExpiresAtMs != nil {
		maxAttr = slog.Int64("max_expires_at_ms", *l.MaxExpiresAtMs)
	} else {
		maxAttr = slog.Any("max_expires_at_ms", nil)
	}
	return slog.GroupValue(
		slog.String("username", l.Username),
		slog.String("password", redactedPasswordValue),
		slog.Int64("expires_at_ms", l.ExpiresAtMs),
		maxAttr,
	)
}

// MarshalJSON encodes the temporary login as JSON with its password redacted so
// serialized responses and logs never leak the secret.
//
//	login := ferricstore.TemporaryLogin{Username: "mailer.1", Password: "secret", ExpiresAtMs: 1000}
//	encoded, err := json.Marshal(login)
//	if err != nil {
//		return err
//	}
//	fmt.Println(string(encoded))
func (l TemporaryLogin) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Username       string `json:"username"`
		Password       string `json:"password"`
		ExpiresAtMs    int64  `json:"expires_at_ms"`
		MaxExpiresAtMs *int64 `json:"max_expires_at_ms"`
	}{
		Username:       l.Username,
		Password:       redactedPasswordValue,
		ExpiresAtMs:    l.ExpiresAtMs,
		MaxExpiresAtMs: l.MaxExpiresAtMs,
	})
}

func formatOptionalInt64(value *int64) string {
	if value == nil {
		return "<nil>"
	}
	return strconv.FormatInt(*value, 10)
}

// TemporaryLoginRenewal is the server reply from [Client.RenewTemporaryLogin]
// containing the updated expiry and optional lifetime cap.
//
//	renewal, err := client.RenewTemporaryLogin(ctx, "mailer.abc123", 600)
//	if err != nil {
//		return err
//	}
//	fmt.Println(renewal.Username, renewal.ExpiresAtMs)
type TemporaryLoginRenewal struct {
	// Username is the temporary ACL username that was renewed.
	Username string
	// ExpiresAtMs is the new expiry timestamp from the server, in milliseconds
	// since the Unix epoch.
	ExpiresAtMs int64
	// MaxExpiresAtMs is the hard lifetime ceiling from the server in milliseconds
	// since the Unix epoch when the login was issued with MaxSeconds, or nil.
	MaxExpiresAtMs *int64

	serverNowMs    int64
	hasServerNowMs bool
	ttlMs          int64
	hasTTLMs       bool
	remainingMs    int64
	hasRemainingMs bool
}

// IssuedTemporaryLogin describes one active temporary login returned by
// [Client.ListTemporaryLogins]. Passwords are never returned when listing.
//
//	logins, err := client.ListTemporaryLogins(ctx, nil)
//	if err != nil {
//		return err
//	}
//	for _, entry := range logins {
//		fmt.Println(entry.Username, entry.Issuer, entry.ExpiresAtMs, entry.Rules)
//	}
type IssuedTemporaryLogin struct {
	// Username is the temporary ACL username assigned by the server.
	Username string
	// Issuer is the ACL username that created this temporary login.
	Issuer string
	// ExpiresAtMs is when this login expires unless renewed, in milliseconds
	// since the Unix epoch.
	ExpiresAtMs int64
	// MaxExpiresAtMs is the hard lifetime ceiling in milliseconds since the Unix
	// epoch when issued with MaxSeconds, or nil.
	MaxExpiresAtMs *int64
	// Rules is the server-formatted summary of type, key, and command rules
	// attached to this temporary login.
	Rules string
}

// IssueTemporaryLoginOptions configures [Client.IssueTemporaryLogin]. TTLSeconds
// and at least one entry in Rules are required.
//
//	options := ferricstore.IssueTemporaryLoginOptions{
//		TTLSeconds: 600,
//		MaxSeconds: 3600,
//		Name:       "mailer",
//		Types:      []string{"mail", "sms"},
//		Rules:      []string{"~acme:*", "+@worker"},
//	}
//	login, err := client.IssueTemporaryLogin(ctx, options)
//	if err != nil {
//		return err
//	}
//	fmt.Println(login.Username)
type IssueTemporaryLoginOptions struct {
	// TTLSeconds is the initial lifetime of the login in seconds, from 1 to
	// 604,800 (7 days). Required.
	TTLSeconds int64
	// MaxSeconds is the optional hard lifetime ceiling in seconds, from
	// TTLSeconds to 604,800. Leave 0 to omit MAX and disable worker self-renewal.
	MaxSeconds int64
	// Name is an optional label prefix for the generated username, 1 to 64 ASCII
	// characters matching [A-Za-z0-9._-].
	Name string
	// Types optionally restricts the login to Flows of these types. Each entry
	// must be non-empty and at most 128 UTF-8 bytes.
	Types []string
	// Rules are the ACL key, command, and category rules granted to the login,
	// such as "~acme:*" and "+@worker". At least one non-empty rule is required.
	Rules []string
}

// RevokeTemporaryLoginsOptions selects which temporary logins
// [Client.RevokeTemporaryLogins] revokes: either specific Usernames, All logins
// issued by the caller, or All logins issued by IssuedBy.
//
//	revoked, err := client.RevokeTemporaryLogins(ctx, ferricstore.RevokeTemporaryLoginsOptions{
//		All:      true,
//		IssuedBy: "scaler",
//	})
//	if err != nil {
//		return err
//	}
//	fmt.Println("revoked", revoked)
type RevokeTemporaryLoginsOptions struct {
	// Usernames revokes these specific temporary login usernames. Cannot be
	// combined with All or IssuedBy.
	Usernames []string
	// All revokes every active temporary login issued by the authenticated user,
	// or by IssuedBy when IssuedBy is also set.
	All bool
	// IssuedBy scopes All revocation to logins created by this issuer username
	// (requires All to be true and administrator permissions).
	IssuedBy string
}

// ListTemporaryLoginsOptions filters which active temporary logins
// [Client.ListTemporaryLogins] returns. Set either All or IssuedBy, or pass nil
// to list logins issued by the authenticated user.
//
//	logins, err := client.ListTemporaryLogins(ctx, &ferricstore.ListTemporaryLoginsOptions{
//		All: true,
//	})
//	if err != nil {
//		return err
//	}
//	fmt.Println("active temporary logins:", len(logins))
type ListTemporaryLoginsOptions struct {
	// All lists every active temporary login across all issuers (requires
	// administrator permissions). Mutually exclusive with IssuedBy.
	All bool
	// IssuedBy lists active temporary logins created by this issuer username
	// (requires administrator permissions for other issuers). Mutually exclusive
	// with All.
	IssuedBy string
}

// LoginExpiringEvent notifies a worker's OnLoginExpiring callback that its
// temporary login can no longer be extended and graceful drain has begun. It
// never contains the login password.
//
//	options := ferricstore.WorkerOptions{
//		OnLoginExpiring: func(event ferricstore.LoginExpiringEvent) {
//			slog.Info("worker login expiring, draining",
//				"username", event.Username,
//				"reason", event.Reason,
//				"expires_at_ms", event.ExpiresAtMs)
//		},
//	}
//	_ = options
type LoginExpiringEvent struct {
	// Username is the temporary ACL username that reached its lifetime limit or
	// was revoked.
	Username string
	// ExpiresAtMs is the last known server expiry timestamp in milliseconds since
	// the Unix epoch.
	ExpiresAtMs int64
	// MaxExpiresAtMs is the server-enforced lifetime ceiling in milliseconds
	// since the Unix epoch, or nil if unknown.
	MaxExpiresAtMs *int64
	// Reason is "max_lifetime_reached" when the login reached its MAX cap, or
	// "revoked_or_expired" when renewal was refused as revoked or expired.
	Reason string
}

// IssueTemporaryLogin creates a short-lived, scoped ACL login using ACL ISSUE.
// Set MaxSeconds to let workers using the returned credentials renew the login
// automatically until the ceiling is reached. Needs ferricstore2 v0.2.17 or
// newer and an issuer or administrator user.
//
//	login, err := client.IssueTemporaryLogin(ctx, ferricstore.IssueTemporaryLoginOptions{
//		TTLSeconds: 600,
//		MaxSeconds: 3600,
//		Name:       "mailer",
//		Types:      []string{"mail", "sms"},
//		Rules:      []string{"~acme:*", "+@worker"},
//	})
//	if err != nil {
//		return err
//	}
//	fmt.Println("issued", login.Username, "expires", login.ExpiresAtMs)
func (c *Client) IssueTemporaryLogin(ctx context.Context, opts IssueTemporaryLoginOptions) (*TemporaryLogin, error) {
	if err := validateIssueTemporaryLoginOptions(opts); err != nil {
		return nil, err
	}
	args := make([]any, 0, 8+2*len(opts.Types)+len(opts.Rules))
	args = append(args, "ACL", "ISSUE", "TTL", strconv.FormatInt(opts.TTLSeconds, 10))
	if opts.MaxSeconds > 0 {
		args = append(args, "MAX", strconv.FormatInt(opts.MaxSeconds, 10))
	}
	if opts.Name != "" {
		args = append(args, "NAME", opts.Name)
	}
	for _, flowType := range opts.Types {
		args = append(args, "TYPE", flowType)
	}
	for _, rule := range opts.Rules {
		args = append(args, rule)
	}
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, wrapTemporaryLoginServerError(err)
	}
	return decodeTemporaryLogin(value)
}

// RenewTemporaryLogin extends the expiry of a temporary login using ACL RENEW.
// An issuer or administrator can extend any login it owns; a temporary login
// issued with MAX can extend itself (clamped by the server to its original TTL
// and MAX ceiling). Needs ferricstore2 v0.2.17 or newer.
//
//	renewal, err := client.RenewTemporaryLogin(ctx, "mailer.abc123", 600)
//	if err != nil {
//		return err
//	}
//	fmt.Println("renewed until", renewal.ExpiresAtMs)
func (c *Client) RenewTemporaryLogin(ctx context.Context, username string, ttlSeconds int64) (*TemporaryLoginRenewal, error) {
	if strings.TrimSpace(username) == "" {
		return nil, errors.New("temporary login username must be non-empty")
	}
	if ttlSeconds < minTemporaryLoginTTLSeconds || ttlSeconds > maxTemporaryLoginTTLSeconds {
		return nil, fmt.Errorf(
			"temporary login TTLSeconds must be between %d and %d",
			minTemporaryLoginTTLSeconds, maxTemporaryLoginTTLSeconds,
		)
	}
	value, err := c.typedReply(ctx, "ACL", "RENEW", username, "TTL", strconv.FormatInt(ttlSeconds, 10))
	if err != nil {
		return nil, wrapTemporaryLoginServerError(err)
	}
	return decodeTemporaryLoginRenewal(value)
}

// RevokeTemporaryLogins revokes one or more temporary logins using ACL REVOKE
// and returns the number of revoked logins. Needs ferricstore2 v0.2.17 or
// newer.
//
//	revoked, err := client.RevokeTemporaryLogins(ctx, ferricstore.RevokeTemporaryLoginsOptions{
//		Usernames: []string{"mailer.abc123"},
//	})
//	if err != nil {
//		return err
//	}
//	fmt.Println("revoked", revoked)
func (c *Client) RevokeTemporaryLogins(ctx context.Context, opts RevokeTemporaryLoginsOptions) (int64, error) {
	if err := validateRevokeTemporaryLoginsOptions(opts); err != nil {
		return 0, err
	}
	var args []any
	if opts.All {
		args = []any{"ACL", "REVOKE", "ALL"}
		if opts.IssuedBy != "" {
			args = append(args, "BY", opts.IssuedBy)
		}
	} else {
		args = make([]any, 0, 2+len(opts.Usernames))
		args = append(args, "ACL", "REVOKE")
		for _, username := range opts.Usernames {
			args = append(args, username)
		}
	}
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return 0, wrapTemporaryLoginServerError(err)
	}
	count, err := responseInt64(value, nil)
	if err != nil {
		return 0, fmt.Errorf("decode ACL REVOKE count: %w", err)
	}
	if count < 0 {
		return 0, fmt.Errorf("ACL REVOKE count %d must be non-negative", count)
	}
	return count, nil
}

// ListTemporaryLogins lists active temporary logins using ACL ISSUED. Pass nil
// for opts to list logins created by the authenticated user, or set All or
// IssuedBy when authenticated as an administrator. Needs ferricstore2 v0.2.17
// or newer.
//
//	logins, err := client.ListTemporaryLogins(ctx, nil)
//	if err != nil {
//		return err
//	}
//	fmt.Println("issued logins:", len(logins))
func (c *Client) ListTemporaryLogins(ctx context.Context, opts *ListTemporaryLoginsOptions) ([]IssuedTemporaryLogin, error) {
	args := []any{"ACL", "ISSUED"}
	if opts != nil {
		if opts.All && opts.IssuedBy != "" {
			return nil, errors.New("ListTemporaryLoginsOptions cannot set both All and IssuedBy")
		}
		if opts.All {
			args = append(args, "ALL")
		} else if opts.IssuedBy != "" {
			if strings.TrimSpace(opts.IssuedBy) == "" {
				return nil, errors.New("ListTemporaryLoginsOptions.IssuedBy must be non-empty")
			}
			args = append(args, "BY", opts.IssuedBy)
		}
	}
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, wrapTemporaryLoginServerError(err)
	}
	return decodeIssuedTemporaryLogins(value)
}

func validateIssueTemporaryLoginOptions(opts IssueTemporaryLoginOptions) error {
	if opts.TTLSeconds < minTemporaryLoginTTLSeconds || opts.TTLSeconds > maxTemporaryLoginTTLSeconds {
		return fmt.Errorf(
			"temporary login TTLSeconds must be between %d and %d",
			minTemporaryLoginTTLSeconds, maxTemporaryLoginTTLSeconds,
		)
	}
	if opts.MaxSeconds < 0 {
		return errors.New("temporary login MaxSeconds must be non-negative")
	}
	if opts.MaxSeconds > 0 {
		if opts.MaxSeconds < opts.TTLSeconds || opts.MaxSeconds > maxTemporaryLoginTTLSeconds {
			return fmt.Errorf(
				"temporary login MaxSeconds must be between TTLSeconds (%d) and %d",
				opts.TTLSeconds, maxTemporaryLoginTTLSeconds,
			)
		}
	}
	if opts.Name != "" {
		if len(opts.Name) > maxTemporaryLoginNameBytes {
			return fmt.Errorf("temporary login Name must be at most %d ASCII characters", maxTemporaryLoginNameBytes)
		}
		for index := 0; index < len(opts.Name); index++ {
			if !isTemporaryLoginNameByte(opts.Name[index]) {
				return fmt.Errorf("temporary login Name %q may contain only ASCII letters, digits, '.', '_' and '-'", opts.Name)
			}
		}
	}
	for _, flowType := range opts.Types {
		if flowType == "" || len(flowType) > maxTemporaryLoginTypeBytes {
			return fmt.Errorf("temporary login Type must be between 1 and %d UTF-8 bytes", maxTemporaryLoginTypeBytes)
		}
	}
	if len(opts.Rules) == 0 {
		return errors.New("temporary login requires at least one ACL rule")
	}
	for _, rule := range opts.Rules {
		if strings.TrimSpace(rule) == "" {
			return errors.New("temporary login rules must be non-empty strings")
		}
	}
	return nil
}

func isTemporaryLoginNameByte(b byte) bool {
	return (b >= 'A' && b <= 'Z') ||
		(b >= 'a' && b <= 'z') ||
		(b >= '0' && b <= '9') ||
		b == '.' || b == '_' || b == '-'
}

func validateRevokeTemporaryLoginsOptions(opts RevokeTemporaryLoginsOptions) error {
	if opts.All {
		if len(opts.Usernames) > 0 {
			return errors.New("RevokeTemporaryLoginsOptions cannot combine All with Usernames")
		}
		if opts.IssuedBy != "" && strings.TrimSpace(opts.IssuedBy) == "" {
			return errors.New("RevokeTemporaryLoginsOptions.IssuedBy must be non-empty")
		}
		return nil
	}
	if opts.IssuedBy != "" {
		return errors.New("RevokeTemporaryLoginsOptions.IssuedBy requires All to be true")
	}
	if len(opts.Usernames) == 0 {
		return errors.New("RevokeTemporaryLoginsOptions requires at least one username or All")
	}
	for _, username := range opts.Usernames {
		if strings.TrimSpace(username) == "" {
			return errors.New("RevokeTemporaryLoginsOptions.Usernames entries must be non-empty")
		}
	}
	return nil
}

func decodeTemporaryLogin(value any) (*TemporaryLogin, error) {
	mapping, err := nativeMap(value)
	if err != nil {
		return nil, fmt.Errorf("decode ACL ISSUE response: %w", err)
	}
	username, err := requiredResponseStringField(mapping, "username", "temporary login")
	if err != nil {
		return nil, err
	}
	password, err := requiredResponseStringField(mapping, "password", "temporary login")
	if err != nil {
		return nil, err
	}
	expiresAtMs, err := requiredResponseInt64Field(mapping, "expires_at_ms", "temporary login")
	if err != nil {
		return nil, err
	}
	maxExpiresAtMs, err := optionalResponseInt64PtrField(mapping, "max_expires_at_ms", "temporary login")
	if err != nil {
		return nil, err
	}
	return &TemporaryLogin{
		Username:       username,
		Password:       password,
		ExpiresAtMs:    expiresAtMs,
		MaxExpiresAtMs: maxExpiresAtMs,
	}, nil
}

func decodeTemporaryLoginRenewal(value any) (*TemporaryLoginRenewal, error) {
	mapping, err := nativeMap(value)
	if err != nil {
		return nil, fmt.Errorf("decode ACL RENEW response: %w", err)
	}
	username, err := requiredResponseStringField(mapping, "username", "temporary login renewal")
	if err != nil {
		return nil, err
	}
	expiresAtMs, err := requiredResponseInt64Field(mapping, "expires_at_ms", "temporary login renewal")
	if err != nil {
		return nil, err
	}
	maxExpiresAtMs, err := optionalResponseInt64PtrField(mapping, "max_expires_at_ms", "temporary login renewal")
	if err != nil {
		return nil, err
	}
	out := &TemporaryLoginRenewal{
		Username:       username,
		ExpiresAtMs:    expiresAtMs,
		MaxExpiresAtMs: maxExpiresAtMs,
	}
	if v, err := optionalResponseInt64PtrField(mapping, "server_now_ms", "temporary login renewal"); err == nil && v != nil {
		out.serverNowMs, out.hasServerNowMs = *v, true
	}
	if v, err := optionalResponseInt64PtrField(mapping, "ttl_ms", "temporary login renewal"); err == nil && v != nil {
		out.ttlMs, out.hasTTLMs = *v, true
	}
	if v, err := optionalResponseInt64PtrField(mapping, "remaining_ms", "temporary login renewal"); err == nil && v != nil {
		out.remainingMs, out.hasRemainingMs = *v, true
	}
	return out, nil
}

func decodeIssuedTemporaryLogins(value any) ([]IssuedTemporaryLogin, error) {
	if value == nil {
		return []IssuedTemporaryLogin{}, nil
	}
	items, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("decode ACL ISSUED response: expected array, got %T", value)
	}
	out := make([]IssuedTemporaryLogin, 0, len(items))
	for index, item := range items {
		mapping, err := nativeMap(item)
		if err != nil {
			return nil, fmt.Errorf("decode ACL ISSUED entry %d: %w", index, err)
		}
		username, err := requiredResponseStringField(mapping, "username", "issued temporary login")
		if err != nil {
			return nil, err
		}
		issuer, err := requiredResponseStringField(mapping, "issuer", "issued temporary login")
		if err != nil {
			return nil, err
		}
		expiresAtMs, err := requiredResponseInt64Field(mapping, "expires_at_ms", "issued temporary login")
		if err != nil {
			return nil, err
		}
		maxExpiresAtMs, err := optionalResponseInt64PtrField(mapping, "max_expires_at_ms", "issued temporary login")
		if err != nil {
			return nil, err
		}
		rules, err := optionalResponseStringValue(mapping["rules"], "issued temporary login rules")
		if err != nil {
			return nil, err
		}
		out = append(out, IssuedTemporaryLogin{
			Username:       username,
			Issuer:         issuer,
			ExpiresAtMs:    expiresAtMs,
			MaxExpiresAtMs: maxExpiresAtMs,
			Rules:          rules,
		})
	}
	return out, nil
}

func requiredResponseInt64Field(mapping map[string]any, key, context string) (int64, error) {
	value, found := mapping[key]
	if !found || value == nil {
		return 0, fmt.Errorf("decode %s %s: missing integer field", context, key)
	}
	parsed, err := topologyInteger(value, key)
	if err != nil {
		return 0, fmt.Errorf("decode %s %s: %w", context, key, err)
	}
	return parsed, nil
}

func optionalResponseInt64PtrField(mapping map[string]any, key, context string) (*int64, error) {
	value, found := mapping[key]
	if !found || value == nil {
		return nil, nil
	}
	parsed, err := topologyInteger(value, key)
	if err != nil {
		return nil, fmt.Errorf("decode %s %s: %w", context, key, err)
	}
	return &parsed, nil
}

func wrapTemporaryLoginServerError(err error) error {
	if err == nil {
		return nil
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "unknown subcommand") {
		return fmt.Errorf("temporary logins require ferricstore2 v0.2.17 or newer: %w", err)
	}
	if strings.Contains(lower, "cluster.upgrade finalize") || strings.Contains(lower, "format level") {
		return fmt.Errorf("temporary logins require finalizing the cluster upgrade (CLUSTER.UPGRADE FINALIZE): %w", err)
	}
	return err
}
