package ferricstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"
)

type tempLoginFakeExecutor struct {
	lastArgs []any
	calls    [][]any
	reply    any
	err      error
}

func (f *tempLoginFakeExecutor) Do(_ context.Context, args ...any) (any, error) {
	copied := append([]any(nil), args...)
	f.lastArgs = copied
	f.calls = append(f.calls, copied)
	return f.reply, f.err
}

func TestIssueTemporaryLoginWireShapeAndResponse(t *testing.T) {
	maxExp := int64(1_798_668_200_000)
	exec := &tempLoginFakeExecutor{
		reply: map[string]any{
			"username":          []byte("mailer.abc123"),
			"password":          []byte("s3cr3t-p@ssw0rd-token"),
			"expires_at_ms":     int64(1_798_668_160_000),
			"max_expires_at_ms": maxExp,
		},
	}
	client := NewClientWithExecutor(exec)

	login, err := client.IssueTemporaryLogin(context.Background(), IssueTemporaryLoginOptions{
		TTLSeconds: 600,
		MaxSeconds: 3600,
		Name:       "mailer",
		Types:      []string{"mail", "sms"},
		Rules:      []string{"~acme:*", "+@worker"},
	})
	if err != nil {
		t.Fatalf("IssueTemporaryLogin failed: %v", err)
	}

	wantArgs := []any{
		"ACL", "ISSUE",
		"TTL", "600",
		"MAX", "3600",
		"NAME", "mailer",
		"TYPE", "mail",
		"TYPE", "sms",
		"~acme:*", "+@worker",
	}
	if !reflect.DeepEqual(exec.lastArgs, wantArgs) {
		t.Fatalf("wire args = %#v, want %#v", exec.lastArgs, wantArgs)
	}
	if login.Username != "mailer.abc123" {
		t.Fatalf("Username = %q, want mailer.abc123", login.Username)
	}
	if login.Password != "s3cr3t-p@ssw0rd-token" {
		t.Fatalf("Password = %q, want direct secret access", login.Password)
	}
	if login.ExpiresAtMs != 1_798_668_160_000 {
		t.Fatalf("ExpiresAtMs = %d", login.ExpiresAtMs)
	}
	if login.MaxExpiresAtMs == nil || *login.MaxExpiresAtMs != maxExp {
		t.Fatalf("MaxExpiresAtMs = %v, want %d", login.MaxExpiresAtMs, maxExp)
	}
	if !login.CanSelfRenew() {
		t.Fatal("CanSelfRenew() = false, want true when MaxExpiresAtMs is set")
	}
}

func TestIssueTemporaryLoginWithoutMaxCannotSelfRenew(t *testing.T) {
	exec := &tempLoginFakeExecutor{
		reply: map[string]any{
			"username":          []byte("tmp.xyz"),
			"password":          []byte("secret-value"),
			"expires_at_ms":     int64(1_798_668_160_000),
			"max_expires_at_ms": nil,
		},
	}
	client := NewClientWithExecutor(exec)

	login, err := client.IssueTemporaryLogin(context.Background(), IssueTemporaryLoginOptions{
		TTLSeconds: 60,
		Rules:      []string{"~acme:*", "+@read"},
	})
	if err != nil {
		t.Fatalf("IssueTemporaryLogin failed: %v", err)
	}
	wantArgs := []any{"ACL", "ISSUE", "TTL", "60", "~acme:*", "+@read"}
	if !reflect.DeepEqual(exec.lastArgs, wantArgs) {
		t.Fatalf("wire args = %#v, want %#v", exec.lastArgs, wantArgs)
	}
	if login.MaxExpiresAtMs != nil {
		t.Fatalf("MaxExpiresAtMs = %v, want nil", login.MaxExpiresAtMs)
	}
	if login.CanSelfRenew() {
		t.Fatal("CanSelfRenew() = true, want false when MaxExpiresAtMs is nil")
	}
}

func TestTemporaryLoginPasswordRedaction(t *testing.T) {
	secret := "super-secret-temp-login-password-998877"
	maxExp := int64(2000)
	login := &TemporaryLogin{
		Username:       "worker.id1",
		Password:       secret,
		ExpiresAtMs:    1000,
		MaxExpiresAtMs: &maxExp,
	}

	checks := map[string]string{
		"Sprint(ptr)":   fmt.Sprint(login),
		"Sprint(val)":   fmt.Sprint(*login),
		"%+v(ptr)":      fmt.Sprintf("%+v", login),
		"%+v(val)":      fmt.Sprintf("%+v", *login),
		"%#v(ptr)":      fmt.Sprintf("%#v", login),
		"%#v(val)":      fmt.Sprintf("%#v", *login),
		"String(ptr)":   login.String(),
		"GoString(ptr)": login.GoString(),
	}

	for name, output := range checks {
		if strings.Contains(output, secret) {
			t.Errorf("%s leaked password: %s", name, output)
		}
		if !strings.Contains(output, "[REDACTED]") {
			t.Errorf("%s did not contain [REDACTED]: %s", name, output)
		}
	}

	var textBuf bytes.Buffer
	textLog := slog.New(slog.NewTextHandler(&textBuf, nil))
	textLog.Info("issued", "ptr", login, "val", *login)
	if strings.Contains(textBuf.String(), secret) {
		t.Errorf("slog text handler leaked password: %s", textBuf.String())
	}
	if !strings.Contains(textBuf.String(), "[REDACTED]") {
		t.Errorf("slog text handler missing [REDACTED]: %s", textBuf.String())
	}

	var jsonLogBuf bytes.Buffer
	jsonLog := slog.New(slog.NewJSONHandler(&jsonLogBuf, nil))
	jsonLog.Info("issued", "ptr", login, "val", *login)
	if strings.Contains(jsonLogBuf.String(), secret) {
		t.Errorf("slog json handler leaked password: %s", jsonLogBuf.String())
	}
	if !strings.Contains(jsonLogBuf.String(), "[REDACTED]") {
		t.Errorf("slog json handler missing [REDACTED]: %s", jsonLogBuf.String())
	}

	for label, raw := range map[string]any{"ptr": login, "val": *login} {
		encoded, err := json.Marshal(raw)
		if err != nil {
			t.Fatalf("json.Marshal(%s): %v", label, err)
		}
		if strings.Contains(string(encoded), secret) {
			t.Errorf("json.Marshal(%s) leaked password: %s", label, string(encoded))
		}
		if !strings.Contains(string(encoded), "[REDACTED]") {
			t.Errorf("json.Marshal(%s) missing [REDACTED]: %s", label, string(encoded))
		}
	}

	// Nil pointer must never panic on fmt or JSON marshaling.
	var nilLogin *TemporaryLogin
	_ = fmt.Sprint(nilLogin)
	_ = fmt.Sprintf("%#v", nilLogin)
	if encoded, err := json.Marshal(nilLogin); err != nil || string(encoded) != "null" {
		t.Fatalf("json.Marshal(nil) = %q, %v; want null", encoded, err)
	}

	// Direct field access must still return the real password.
	if login.Password != secret {
		t.Fatalf("login.Password = %q, want %q", login.Password, secret)
	}
}

func TestIssueTemporaryLoginValidation(t *testing.T) {
	exec := &tempLoginFakeExecutor{}
	client := NewClientWithExecutor(exec)

	longName := strings.Repeat("a", 65)
	longType := strings.Repeat("x", 129)

	cases := []struct {
		name string
		opts IssueTemporaryLoginOptions
	}{
		{"zero ttl", IssueTemporaryLoginOptions{TTLSeconds: 0, Rules: []string{"+ping"}}},
		{"negative ttl", IssueTemporaryLoginOptions{TTLSeconds: -5, Rules: []string{"+ping"}}},
		{"ttl too large", IssueTemporaryLoginOptions{TTLSeconds: 604_801, Rules: []string{"+ping"}}},
		{"negative max", IssueTemporaryLoginOptions{TTLSeconds: 60, MaxSeconds: -1, Rules: []string{"+ping"}}},
		{"max below ttl", IssueTemporaryLoginOptions{TTLSeconds: 60, MaxSeconds: 59, Rules: []string{"+ping"}}},
		{"max too large", IssueTemporaryLoginOptions{TTLSeconds: 60, MaxSeconds: 604_801, Rules: []string{"+ping"}}},
		{"name too long", IssueTemporaryLoginOptions{TTLSeconds: 60, Name: longName, Rules: []string{"+ping"}}},
		{"name invalid char space", IssueTemporaryLoginOptions{TTLSeconds: 60, Name: "bad name", Rules: []string{"+ping"}}},
		{"name invalid char slash", IssueTemporaryLoginOptions{TTLSeconds: 60, Name: "bad/name", Rules: []string{"+ping"}}},
		{"name non-ascii", IssueTemporaryLoginOptions{TTLSeconds: 60, Name: "café", Rules: []string{"+ping"}}},
		{"empty type", IssueTemporaryLoginOptions{TTLSeconds: 60, Types: []string{""}, Rules: []string{"+ping"}}},
		{"type exceeds 128 utf8 bytes", IssueTemporaryLoginOptions{TTLSeconds: 60, Types: []string{longType}, Rules: []string{"+ping"}}},
		{"missing rules", IssueTemporaryLoginOptions{TTLSeconds: 60}},
		{"empty rule", IssueTemporaryLoginOptions{TTLSeconds: 60, Rules: []string{"~acme:*", ""}}},
		{"whitespace rule", IssueTemporaryLoginOptions{TTLSeconds: 60, Rules: []string{"   "}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exec.calls = nil
			if _, err := client.IssueTemporaryLogin(context.Background(), tc.opts); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
			if len(exec.calls) != 0 {
				t.Fatalf("validation failure sent command %#v", exec.calls)
			}
		})
	}
}

func TestRenewTemporaryLoginWireShapeAndOptionalClockHints(t *testing.T) {
	maxExp := int64(1_798_668_300_000)
	exec := &tempLoginFakeExecutor{
		reply: map[string]any{
			"username":          []byte("mailer.abc123"),
			"expires_at_ms":     int64(1_798_668_200_000),
			"max_expires_at_ms": maxExp,
			"server_now_ms":     int64(1_798_668_100_000),
			"ttl_ms":            int64(100_000),
			"remaining_ms":      int64(100_000),
		},
	}
	client := NewClientWithExecutor(exec)

	renewal, err := client.RenewTemporaryLogin(context.Background(), "mailer.abc123", 604_800)
	if err != nil {
		t.Fatalf("RenewTemporaryLogin failed: %v", err)
	}
	wantArgs := []any{"ACL", "RENEW", "mailer.abc123", "TTL", "604800"}
	if !reflect.DeepEqual(exec.lastArgs, wantArgs) {
		t.Fatalf("wire args = %#v, want %#v", exec.lastArgs, wantArgs)
	}
	if renewal.Username != "mailer.abc123" || renewal.ExpiresAtMs != 1_798_668_200_000 {
		t.Fatalf("unexpected renewal: %+v", renewal)
	}
	if renewal.MaxExpiresAtMs == nil || *renewal.MaxExpiresAtMs != maxExp {
		t.Fatalf("MaxExpiresAtMs = %v, want %d", renewal.MaxExpiresAtMs, maxExp)
	}

	// Validation
	if _, err := client.RenewTemporaryLogin(context.Background(), "", 60); err == nil {
		t.Fatal("expected error for empty username")
	}
	if _, err := client.RenewTemporaryLogin(context.Background(), "u", 0); err == nil {
		t.Fatal("expected error for ttl 0")
	}
	if _, err := client.RenewTemporaryLogin(context.Background(), "u", 604_801); err == nil {
		t.Fatal("expected error for ttl > 604800")
	}
}

func TestRevokeTemporaryLoginsWireShapesAndValidation(t *testing.T) {
	exec := &tempLoginFakeExecutor{reply: int64(2)}
	client := NewClientWithExecutor(exec)

	count, err := client.RevokeTemporaryLogins(context.Background(), RevokeTemporaryLoginsOptions{
		Usernames: []string{"w.1", "w.2"},
	})
	if err != nil || count != 2 {
		t.Fatalf("Revoke by usernames = %d, %v", count, err)
	}
	if want := []any{"ACL", "REVOKE", "w.1", "w.2"}; !reflect.DeepEqual(exec.lastArgs, want) {
		t.Fatalf("wire args = %#v, want %#v", exec.lastArgs, want)
	}

	count, err = client.RevokeTemporaryLogins(context.Background(), RevokeTemporaryLoginsOptions{All: true})
	if err != nil || count != 2 {
		t.Fatalf("Revoke ALL = %d, %v", count, err)
	}
	if want := []any{"ACL", "REVOKE", "ALL"}; !reflect.DeepEqual(exec.lastArgs, want) {
		t.Fatalf("wire args = %#v, want %#v", exec.lastArgs, want)
	}

	count, err = client.RevokeTemporaryLogins(context.Background(), RevokeTemporaryLoginsOptions{
		All:      true,
		IssuedBy: "scaler",
	})
	if err != nil || count != 2 {
		t.Fatalf("Revoke ALL BY = %d, %v", count, err)
	}
	if want := []any{"ACL", "REVOKE", "ALL", "BY", "scaler"}; !reflect.DeepEqual(exec.lastArgs, want) {
		t.Fatalf("wire args = %#v, want %#v", exec.lastArgs, want)
	}

	invalid := []RevokeTemporaryLoginsOptions{
		{},
		{All: true, Usernames: []string{"w.1"}},
		{IssuedBy: "scaler"},
		{Usernames: []string{"w.1", ""}},
		{All: true, IssuedBy: "   "},
	}
	for _, opts := range invalid {
		if _, err := client.RevokeTemporaryLogins(context.Background(), opts); err == nil {
			t.Fatalf("expected validation error for %+v", opts)
		}
	}
}

func TestListTemporaryLoginsWireShapesAndDecoding(t *testing.T) {
	maxExp := int64(2000)
	exec := &tempLoginFakeExecutor{
		reply: []any{
			map[string]any{
				"username":          []byte("w1.aaa"),
				"issuer":            []byte("scaler"),
				"expires_at_ms":     int64(1000),
				"max_expires_at_ms": nil,
				"rules":             []byte("type mail ~acme:* +@worker"),
			},
			map[string]any{
				"username":          []byte("w2.bbb"),
				"issuer":            []byte("default"),
				"expires_at_ms":     int64(1500),
				"max_expires_at_ms": maxExp,
				"rules":             []byte("~* +ping"),
			},
		},
	}
	client := NewClientWithExecutor(exec)

	list, err := client.ListTemporaryLogins(context.Background(), nil)
	if err != nil {
		t.Fatalf("ListTemporaryLogins(nil): %v", err)
	}
	if want := []any{"ACL", "ISSUED"}; !reflect.DeepEqual(exec.lastArgs, want) {
		t.Fatalf("wire args = %#v, want %#v", exec.lastArgs, want)
	}
	if len(list) != 2 {
		t.Fatalf("len(list) = %d, want 2", len(list))
	}
	if list[0].Username != "w1.aaa" || list[0].Issuer != "scaler" || list[0].MaxExpiresAtMs != nil || list[0].Rules != "type mail ~acme:* +@worker" {
		t.Fatalf("list[0] = %+v", list[0])
	}
	if list[1].Username != "w2.bbb" || list[1].MaxExpiresAtMs == nil || *list[1].MaxExpiresAtMs != maxExp {
		t.Fatalf("list[1] = %+v", list[1])
	}

	if _, err := client.ListTemporaryLogins(context.Background(), &ListTemporaryLoginsOptions{All: true}); err != nil {
		t.Fatalf("ListTemporaryLogins(All): %v", err)
	}
	if want := []any{"ACL", "ISSUED", "ALL"}; !reflect.DeepEqual(exec.lastArgs, want) {
		t.Fatalf("wire args = %#v, want %#v", exec.lastArgs, want)
	}

	if _, err := client.ListTemporaryLogins(context.Background(), &ListTemporaryLoginsOptions{IssuedBy: "scaler"}); err != nil {
		t.Fatalf("ListTemporaryLogins(IssuedBy): %v", err)
	}
	if want := []any{"ACL", "ISSUED", "BY", "scaler"}; !reflect.DeepEqual(exec.lastArgs, want) {
		t.Fatalf("wire args = %#v, want %#v", exec.lastArgs, want)
	}

	if _, err := client.ListTemporaryLogins(context.Background(), &ListTemporaryLoginsOptions{All: true, IssuedBy: "scaler"}); err == nil {
		t.Fatal("expected error when both All and IssuedBy are set")
	}
	if _, err := client.ListTemporaryLogins(context.Background(), &ListTemporaryLoginsOptions{IssuedBy: "   "}); err == nil {
		t.Fatal("expected error for blank IssuedBy")
	}
}

func TestTemporaryLoginServerCompatibilityErrors(t *testing.T) {
	cases := []struct {
		name      string
		serverErr error
		wantPart  string
	}{
		{
			name:      "older server unknown subcommand",
			serverErr: NativeError{Status: nativeStatusError, Value: []byte("ERR unknown subcommand 'issue'")},
			wantPart:  "v0.2.17",
		},
		{
			name:      "unfinalized cluster upgrade",
			serverErr: NativeError{Status: nativeStatusError, Value: []byte("ERR ACL ISSUE needs format level 4 (currently 3); send CLUSTER.UPGRADE FINALIZE")},
			wantPart:  "CLUSTER.UPGRADE FINALIZE",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := NewClientWithExecutor(&tempLoginFakeExecutor{err: tc.serverErr})
			_, err := client.IssueTemporaryLogin(context.Background(), IssueTemporaryLoginOptions{
				TTLSeconds: 60,
				Rules:      []string{"+ping"},
			})
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), tc.wantPart) {
				t.Fatalf("error %q missing %q", err.Error(), tc.wantPart)
			}
			if lostTheServer(err) {
				t.Fatalf("error %v must be non-retryable", err)
			}
			var nativeErr NativeError
			if !errors.As(err, &nativeErr) {
				t.Fatalf("error %v lost wrapped NativeError", err)
			}
		})
	}
}
