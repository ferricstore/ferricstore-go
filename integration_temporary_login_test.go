//go:build integration

package ferricstore

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func integrationClientAs(t *testing.T, username, password string, codec Codec) *Client {
	t.Helper()
	if integrationUsesHTTP() {
		rawURL := os.Getenv("FERRICSTORE_URL")
		opts := integrationHTTPOptionsWithoutAuth()
		opts = append(opts, WithHTTPBasicAuth(username, password))
		client, err := NewClientFromURL(rawURL, WithCodec(codec), WithHTTPOptions(opts...))
		if err != nil {
			t.Fatalf("create HTTP client for %s: %v", username, err)
		}
		return client
	}
	return NewClient(integrationAddress(), WithCodec(codec), WithNativeOptions(
		WithNativeCredentials(username, password),
		WithNativeHeartbeat(0, 0),
	))
}

func integrationHTTPOptionsWithoutAuth() []HTTPOption {
	http2 := !strings.EqualFold(strings.TrimSpace(os.Getenv("FERRICSTORE_HTTP2")), "false")
	options := []HTTPOption{WithHTTP2(http2)}
	if path := os.Getenv("FERRICSTORE_CA_FILE"); path != "" {
		base := integrationHTTPOptions()
		// Keep TLS config from base options by applying onto a temporary httpOptions.
		var parsed httpOptions
		applyHTTPOptions(&parsed, base...)
		if parsed.TLSConfig != nil {
			options = append(options, WithHTTPTLSConfig(parsed.TLSConfig))
		}
	}
	return options
}

func TestIntegrationTemporaryLoginLifecycleAndScoping(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()

	admin := integrationClient(JSONCodec{})
	defer admin.Close()

	runID := integrationSuffix("templogin")
	allowedType := "tl-mail-" + runID
	secondType := "tl-sms-" + runID
	deniedType := "tl-pay-" + runID
	allowedPartition := "tl:acme:" + runID
	deniedPartition := "tl:other:" + runID

	// Issue a scoped, self-renewable temporary login with multiple TYPE entries.
	login, err := admin.IssueTemporaryLogin(ctx, IssueTemporaryLoginOptions{
		TTLSeconds: 60,
		MaxSeconds: 300,
		Name:       "mailer",
		Types:      []string{allowedType, secondType},
		Rules:      []string{"~" + allowedPartition, "+@worker"},
	})
	if err != nil {
		t.Fatalf("IssueTemporaryLogin: %v", err)
	}
	if !strings.HasPrefix(login.Username, "mailer.") {
		t.Fatalf("Username = %q, want prefix mailer.", login.Username)
	}
	if login.Password == "" || login.ExpiresAtMs <= 0 || !login.CanSelfRenew() {
		t.Fatalf("unexpected TemporaryLogin fields: %+v", login)
	}
	if strings.Contains(fmt.Sprint(login), login.Password) {
		t.Fatal("fmt.Sprint leaked temporary login password")
	}

	// ListTemporaryLogins (own, All, and IssuedBy).
	listed, err := admin.ListTemporaryLogins(ctx, nil)
	if err != nil {
		t.Fatalf("ListTemporaryLogins(nil): %v", err)
	}
	found := false
	for _, entry := range listed {
		if entry.Username == login.Username {
			found = true
			if entry.MaxExpiresAtMs == nil || *entry.MaxExpiresAtMs != *login.MaxExpiresAtMs {
				t.Fatalf("listed MaxExpiresAtMs = %v, want %d", entry.MaxExpiresAtMs, *login.MaxExpiresAtMs)
			}
			if !strings.Contains(entry.Rules, allowedType) || !strings.Contains(entry.Rules, secondType) {
				t.Fatalf("listed Rules %q missing issued types", entry.Rules)
			}
		}
	}
	if !found {
		t.Fatalf("ListTemporaryLogins(nil) did not include %q: %+v", login.Username, listed)
	}

	allListed, err := admin.ListTemporaryLogins(ctx, &ListTemporaryLoginsOptions{All: true})
	if err != nil || len(allListed) == 0 {
		t.Fatalf("ListTemporaryLogins(All) = %+v, %v", allListed, err)
	}
	issuerName, err := admin.ACLWhoAmI(ctx)
	if err != nil {
		t.Fatalf("ACLWhoAmI: %v", err)
	}
	byListed, err := admin.ListTemporaryLogins(ctx, &ListTemporaryLoginsOptions{IssuedBy: issuerName})
	if err != nil || len(byListed) == 0 {
		t.Fatalf("ListTemporaryLogins(IssuedBy %q) = %+v, %v", issuerName, byListed, err)
	}

	// Seed allowed and denied Flows.
	if _, err := admin.Create(ctx, CreateOptions{ID: "ok-mail:" + runID, Type: allowedType, PartitionKey: allowedPartition, Payload: "hello"}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Create(ctx, CreateOptions{ID: "ok-sms:" + runID, Type: secondType, PartitionKey: allowedPartition, Payload: "hi"}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Create(ctx, CreateOptions{ID: "bad-type:" + runID, Type: deniedType, PartitionKey: allowedPartition, Payload: "no"}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Create(ctx, CreateOptions{ID: "bad-part:" + runID, Type: allowedType, PartitionKey: deniedPartition, Payload: "no"}); err != nil {
		t.Fatal(err)
	}

	tempClient := integrationClientAs(t, login.Username, login.Password, JSONCodec{})
	defer tempClient.Close()

	// Allowed types and partition succeed.
	if rec, err := tempClient.Get(ctx, "ok-mail:"+runID, allowedPartition, nil); err != nil || rec == nil {
		t.Fatalf("tempClient Get allowed mail = %+v, %v", rec, err)
	}
	if rec, err := tempClient.Get(ctx, "ok-sms:"+runID, allowedPartition, nil); err != nil || rec == nil {
		t.Fatalf("tempClient Get allowed sms = %+v, %v", rec, err)
	}
	// Denied type, denied partition, and ACL WHOAMI fail with NOPERM.
	if _, err := tempClient.Get(ctx, "bad-type:"+runID, allowedPartition, nil); err == nil || !strings.Contains(err.Error(), "NOPERM") {
		t.Fatalf("denied type Get err = %v, want NOPERM", err)
	}
	if _, err := tempClient.Get(ctx, "bad-part:"+runID, deniedPartition, nil); err == nil || !strings.Contains(err.Error(), "NOPERM") {
		t.Fatalf("denied partition Get err = %v, want NOPERM", err)
	}
	if _, err := tempClient.ACLWhoAmI(ctx); err == nil || !strings.Contains(err.Error(), "NOPERM") {
		t.Fatalf("tempClient ACLWhoAmI err = %v, want NOPERM", err)
	}

	// Renew via issuer (tracked client for strict command coverage).
	renewal, err := admin.RenewTemporaryLogin(ctx, login.Username, 120)
	if err != nil {
		t.Fatalf("RenewTemporaryLogin: %v", err)
	}
	if renewal.Username != login.Username || renewal.ExpiresAtMs < login.ExpiresAtMs {
		t.Fatalf("unexpected renewal: %+v", renewal)
	}

	// Revoke via issuer (tracked client).
	revoked, err := admin.RevokeTemporaryLogins(ctx, RevokeTemporaryLoginsOptions{
		Usernames: []string{login.Username},
	})
	if err != nil || revoked != 1 {
		t.Fatalf("RevokeTemporaryLogins = %d, %v; want 1", revoked, err)
	}

	// Wait briefly and verify revoked login is rejected.
	time.Sleep(200 * time.Millisecond)
	if _, err := tempClient.Get(ctx, "ok-mail:"+runID, allowedPartition, nil); err == nil {
		t.Fatal("revoked temporary login still succeeded")
	}
}

func TestIntegrationTemporaryLoginQueueWorkerSelfRenewalAndDrainAtMax(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()

	admin := integrationClient(JSONCodec{})
	defer admin.Close()

	runID := integrationSuffix("qrenew")
	flowType := "tl-qrenew-" + runID
	partition := "tl:qrenew:" + runID

	login, err := admin.IssueTemporaryLogin(ctx, IssueTemporaryLoginOptions{
		TTLSeconds: 2,
		MaxSeconds: 6,
		Name:       "qworker",
		Types:      []string{flowType},
		Rules:      []string{"~" + partition, "+@worker"},
	})
	if err != nil {
		t.Fatalf("IssueTemporaryLogin: %v", err)
	}
	defer func() {
		_, _ = admin.RevokeTemporaryLogins(context.Background(), RevokeTemporaryLoginsOptions{Usernames: []string{login.Username}})
	}()

	workerClient := integrationClientAs(t, login.Username, login.Password, JSONCodec{})
	defer workerClient.Close()

	var mu sync.Mutex
	handled := make(map[string]int)
	var expiringEvents []LoginExpiringEvent
	expiringCh := make(chan LoginExpiringEvent, 2)

	queue := NewQueueClient(workerClient).Queue(flowType)
	worker := queue.Worker("qworker-1", func(_ context.Context, job FlowRecord) error {
		if strings.HasPrefix(job.ID, "slow:") {
			time.Sleep(500 * time.Millisecond)
		}
		mu.Lock()
		handled[job.ID]++
		mu.Unlock()
		return nil
	}, WorkerOptions{
		PartitionKey: partition,
		BatchSize:    4,
		Concurrency:  2,
		OnLoginExpiring: func(ev LoginExpiringEvent) {
			mu.Lock()
			expiringEvents = append(expiringEvents, ev)
			mu.Unlock()
			select {
			case expiringCh <- ev:
			default:
			}
		},
	})

	handle := worker.Start(ctx, 100*time.Millisecond)

	// Job 1 immediately at t=0.
	job1 := "j1:" + runID
	if _, err := admin.Create(ctx, CreateOptions{ID: job1, Type: flowType, PartitionKey: partition, Payload: "first"}); err != nil {
		t.Fatal(err)
	}
	waitForIntegrationCondition(t, 5*time.Second, "job1 handled", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return handled[job1] == 1
	})

	// Sleep 3s — strictly PAST the initial 2s TTL! Automatic self-renewal must keep the login alive.
	time.Sleep(3 * time.Second)
	job2 := "slow:" + runID
	if _, err := admin.Create(ctx, CreateOptions{ID: job2, Type: flowType, PartitionKey: partition, Payload: "after-ttl"}); err != nil {
		t.Fatal(err)
	}
	waitForIntegrationCondition(t, 5*time.Second, "job2 handled past original TTL", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return handled[job2] == 1
	})

	// Worker must hit MAX (~6s total) and drain cleanly with OnLoginExpiring.
	select {
	case ev := <-expiringCh:
		if ev.Username != login.Username || ev.Reason != "max_lifetime_reached" {
			t.Fatalf("unexpected LoginExpiringEvent: %+v", ev)
		}
	case <-time.After(15 * time.Second):
		handle.Stop()
		t.Fatal("timed out waiting for QueueWorker OnLoginExpiring at MAX")
	}

	result, err := handle.Join()
	if err != nil {
		t.Fatalf("QueueWorker Join after MAX drain = %v, want nil", err)
	}
	if result.Completed < 2 {
		t.Fatalf("QueueWorker Completed = %d, want >= 2", result.Completed)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(expiringEvents) != 1 {
		t.Fatalf("OnLoginExpiring fired %d times, want 1", len(expiringEvents))
	}
}

func TestIntegrationTemporaryLoginWorkflowWorkerSelfRenewalAndDrainAtMax(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()

	admin := integrationClient(JSONCodec{})
	defer admin.Close()

	runID := integrationSuffix("wfrenew")
	flowType := "tl-wfrenew-" + runID
	partition := "tl:wfrenew:" + runID

	login, err := admin.IssueTemporaryLogin(ctx, IssueTemporaryLoginOptions{
		TTLSeconds: 2,
		MaxSeconds: 6,
		Name:       "wfworker",
		Types:      []string{flowType},
		Rules:      []string{"~" + partition, "+@worker"},
	})
	if err != nil {
		t.Fatalf("IssueTemporaryLogin: %v", err)
	}
	defer func() {
		_, _ = admin.RevokeTemporaryLogins(context.Background(), RevokeTemporaryLoginsOptions{Usernames: []string{login.Username}})
	}()

	workerClient := integrationClientAs(t, login.Username, login.Password, JSONCodec{})
	defer workerClient.Close()

	var completedCount atomic.Int32
	expiringCh := make(chan LoginExpiringEvent, 2)

	wf := NewWorkflowClient(workerClient).Workflow(flowType, "step1")
	wf.State("step1", func(_ context.Context, w WorkflowContext) (Outcome, error) {
		return TransitionTo("step2", w.Payload()), nil
	})
	wf.State("step2", func(_ context.Context, _ WorkflowContext) (Outcome, error) {
		completedCount.Add(1)
		return CompleteWith("done"), nil
	})

	handle := wf.Worker("wf-1", nil, WorkerOptions{
		PartitionKey: partition,
		OnLoginExpiring: func(ev LoginExpiringEvent) {
			select {
			case expiringCh <- ev:
			default:
			}
		},
	}).Start(ctx, 100*time.Millisecond)

	// Start one workflow now and another after 3s (past the 2s TTL).
	if _, err := admin.Create(ctx, CreateOptions{ID: "wf1:" + runID, Type: flowType, State: "step1", PartitionKey: partition}); err != nil {
		t.Fatal(err)
	}
	waitForIntegrationCondition(t, 5*time.Second, "wf1 completed", func() bool { return completedCount.Load() >= 1 })

	time.Sleep(3 * time.Second)
	if _, err := admin.Create(ctx, CreateOptions{ID: "wf2:" + runID, Type: flowType, State: "step1", PartitionKey: partition}); err != nil {
		t.Fatal(err)
	}
	waitForIntegrationCondition(t, 5*time.Second, "wf2 completed past TTL", func() bool { return completedCount.Load() >= 2 })

	select {
	case ev := <-expiringCh:
		if ev.Username != login.Username || ev.Reason != "max_lifetime_reached" {
			t.Fatalf("unexpected WorkflowWorker LoginExpiringEvent: %+v", ev)
		}
	case <-time.After(15 * time.Second):
		handle.Stop()
		t.Fatal("timed out waiting for WorkflowWorker OnLoginExpiring at MAX")
	}

	if _, err := handle.Join(); err != nil {
		t.Fatalf("WorkflowWorker Join after MAX drain = %v, want nil", err)
	}
}

func TestIntegrationTemporaryLoginRevocationDrainsWorker(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()

	admin := integrationClient(JSONCodec{})
	defer admin.Close()

	runID := integrationSuffix("revdrain")
	flowType := "tl-revdrain-" + runID
	partition := "tl:revdrain:" + runID

	login, err := admin.IssueTemporaryLogin(ctx, IssueTemporaryLoginOptions{
		TTLSeconds: 2,
		MaxSeconds: 60,
		Name:       "revw",
		Types:      []string{flowType},
		Rules:      []string{"~" + partition, "+@worker"},
	})
	if err != nil {
		t.Fatalf("IssueTemporaryLogin: %v", err)
	}

	workerClient := integrationClientAs(t, login.Username, login.Password, JSONCodec{})
	defer workerClient.Close()

	expiringCh := make(chan LoginExpiringEvent, 2)
	worker := NewQueueClient(workerClient).Queue(flowType).Worker("revw-1", func(context.Context, FlowRecord) error {
		return nil
	}, WorkerOptions{
		PartitionKey: partition,
		OnLoginExpiring: func(ev LoginExpiringEvent) {
			select {
			case expiringCh <- ev:
			default:
			}
		},
	})

	// Use a 5s poll interval so the background login keeper's renewal detects revocation cleanly.
	handle := worker.Start(ctx, 5*time.Second)

	// Give the initial probe a moment to succeed and enter active self-renewal.
	time.Sleep(400 * time.Millisecond)

	revoked, err := admin.RevokeTemporaryLogins(ctx, RevokeTemporaryLoginsOptions{Usernames: []string{login.Username}})
	if err != nil || revoked != 1 {
		handle.Stop()
		t.Fatalf("RevokeTemporaryLogins = %d, %v", revoked, err)
	}

	select {
	case ev := <-expiringCh:
		if ev.Username != login.Username || ev.Reason != "revoked_or_expired" {
			t.Fatalf("unexpected revocation event: %+v", ev)
		}
	case <-time.After(10 * time.Second):
		handle.Stop()
		t.Fatal("timed out waiting for revoked_or_expired LoginExpiringEvent")
	}

	if _, err := handle.Join(); err != nil {
		t.Fatalf("Join after revocation drain = %v, want nil", err)
	}
}

func TestIntegrationTemporaryLoginPushSubscriptionSelfRenewal(t *testing.T) {
	if integrationUsesHTTP() {
		t.Skip("push subscriptions require native TCP")
	}
	ctx, cancel := integrationContext(t)
	defer cancel()

	admin := integrationClient(JSONCodec{})
	defer admin.Close()

	runID := integrationSuffix("pushrenew")
	flowType := "tl-push-" + runID
	partition := "tl:push:" + runID

	login, err := admin.IssueTemporaryLogin(ctx, IssueTemporaryLoginOptions{
		TTLSeconds: 2,
		MaxSeconds: 6,
		Name:       "pushw",
		Types:      []string{flowType},
		Rules:      []string{"~" + partition, "+@worker"},
	})
	if err != nil {
		t.Fatalf("IssueTemporaryLogin: %v", err)
	}
	defer func() {
		_, _ = admin.RevokeTemporaryLogins(context.Background(), RevokeTemporaryLoginsOptions{Usernames: []string{login.Username}})
	}()

	workerClient := integrationClientAs(t, login.Username, login.Password, JSONCodec{})
	defer workerClient.Close()

	expiringCh := make(chan LoginExpiringEvent, 2)
	sub, err := workerClient.OpenPushSubscription(ctx, PushSubscriptionOptions{
		Claim:          ClaimDueOptions{Type: flowType, Worker: "pushw-1", PartitionKey: partition, LeaseMS: 30_000},
		InitialCredits: 4,
		MaxBatch:       2,
		OnLoginExpiring: func(ev LoginExpiringEvent) {
			select {
			case expiringCh <- ev:
			default:
			}
		},
	})
	if err != nil {
		t.Fatalf("OpenPushSubscription: %v", err)
	}
	defer func() { _ = sub.Close(context.Background()) }()

	// Push job 1 at t=0.
	if _, err := admin.Create(ctx, CreateOptions{ID: "p1:" + runID, Type: flowType, PartitionKey: partition}); err != nil {
		t.Fatal(err)
	}
	batch1, err := sub.Next(ctx)
	if err != nil || len(batch1) != 1 {
		t.Fatalf("push batch1 = %+v, %v", batch1, err)
	}
	if _, err := workerClient.CompleteMany(ctx, CompleteManyOptions{Items: batch1}); err != nil {
		t.Fatalf("CompleteMany batch1: %v", err)
	}

	// Sleep 3s (past original 2s TTL!) and verify push subscription is still alive.
	time.Sleep(3 * time.Second)
	if _, err := admin.Create(ctx, CreateOptions{ID: "p2:" + runID, Type: flowType, PartitionKey: partition}); err != nil {
		t.Fatal(err)
	}
	batch2, err := sub.Next(ctx)
	if err != nil || len(batch2) != 1 {
		t.Fatalf("push batch2 past TTL = %+v, %v", batch2, err)
	}
	if _, err := workerClient.CompleteMany(ctx, CompleteManyOptions{Items: batch2}); err != nil {
		t.Fatalf("CompleteMany batch2: %v", err)
	}

	// Wait for MAX to trigger OnLoginExpiring and clean ErrFlowPushClosed.
	select {
	case ev := <-expiringCh:
		if ev.Username != login.Username || ev.Reason != "max_lifetime_reached" {
			t.Fatalf("unexpected push event: %+v", ev)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for push OnLoginExpiring")
	}
	if _, err := sub.Next(ctx); err != ErrFlowPushClosed {
		t.Fatalf("push sub.Next after MAX = %v, want ErrFlowPushClosed", err)
	}
}

func waitForIntegrationCondition(t *testing.T, timeout time.Duration, label string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", label)
		}
		time.Sleep(25 * time.Millisecond)
	}
}
