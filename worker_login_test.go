package ferricstore

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type loginWorkerFakeExecutor struct {
	username    string
	serverClock serverClockObservation

	mu           sync.Mutex
	renewCalls   int
	renewHandler func(ctx context.Context, call int, args []any) (any, error)
	claimHandler func(ctx context.Context, args []any) (any, error)
}

func (e *loginWorkerFakeExecutor) configuredUsername() string {
	return e.username
}

func (e *loginWorkerFakeExecutor) latestServerClock() (serverClockObservation, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.serverClock, e.serverClock.valid
}

func (e *loginWorkerFakeExecutor) Do(ctx context.Context, args ...any) (any, error) {
	name := commandPart(args[0])
	if name == "ACL" && len(args) > 1 && commandPart(args[1]) == "RENEW" {
		e.mu.Lock()
		e.renewCalls++
		call := e.renewCalls
		handler := e.renewHandler
		e.mu.Unlock()
		if handler != nil {
			return handler(ctx, call, args)
		}
		return nil, NativeError{Status: nativeStatusNoPerm, Value: []byte("NOPERM")}
	}
	if name == "FLOW.CLAIM_DUE" {
		e.mu.Lock()
		handler := e.claimHandler
		e.mu.Unlock()
		if handler != nil {
			return handler(ctx, args)
		}
		return []any{}, nil
	}
	return "OK", nil
}

func (e *loginWorkerFakeExecutor) renewCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.renewCalls
}

func TestWorkerLoginNoOpForEmptyAndDefaultUser(t *testing.T) {
	for _, user := range []string{"", "default"} {
		t.Run("user_"+user, func(t *testing.T) {
			exec := &loginWorkerFakeExecutor{username: user}
			client := NewClientWithExecutor(exec)
			worker := NewQueueClient(client).Queue("mail").Worker("w1", func(context.Context, FlowRecord) error {
				return nil
			}, WorkerOptions{})
			handle := worker.Start(context.Background(), 2*time.Millisecond)
			time.Sleep(15 * time.Millisecond)
			handle.Stop()
			if _, err := handle.Join(); err != nil {
				t.Fatalf("Join: %v", err)
			}
			if got := exec.renewCount(); got != 0 {
				t.Fatalf("username=%q sent %d ACL RENEW probes, want 0", user, got)
			}
		})
	}
}

func TestWorkerLoginInitialProbePermanentDisableCases(t *testing.T) {
	cases := []struct {
		name  string
		reply any
		err   error
	}{
		{
			name: "no max_expires_at_ms",
			reply: map[string]any{
				"username":          []byte("w.1"),
				"expires_at_ms":     int64(time.Now().Add(time.Minute).UnixMilli()),
				"max_expires_at_ms": nil,
			},
		},
		{
			name: "NOPERM",
			err:  NativeError{Status: nativeStatusNoPerm, Value: []byte("NOPERM this user has no permissions to run the 'acl.renew' command")},
		},
		{
			name: "no temporary login",
			err:  NativeError{Status: nativeStatusError, Value: []byte("ERR no temporary login 'permanent'; issue another")},
		},
		{
			name: "unknown subcommand old server",
			err:  NativeError{Status: nativeStatusError, Value: []byte("ERR unknown subcommand 'renew'")},
		},
		{
			name: "unfinalized cluster upgrade",
			err:  NativeError{Status: nativeStatusError, Value: []byte("ERR ACL RENEW needs format level 4; send CLUSTER.UPGRADE FINALIZE")},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var called atomic.Int32
			exec := &loginWorkerFakeExecutor{
				username: "w.1",
				renewHandler: func(context.Context, int, []any) (any, error) {
					return tc.reply, tc.err
				},
			}
			client := NewClientWithExecutor(exec)
			worker := NewQueueClient(client).Queue("mail").Worker("w1", func(context.Context, FlowRecord) error {
				return nil
			}, WorkerOptions{
				OnLoginExpiring: func(LoginExpiringEvent) { called.Add(1) },
			})
			handle := worker.Start(context.Background(), 2*time.Millisecond)
			waitFor(t, "initial probe", func() bool { return exec.renewCount() == 1 })
			time.Sleep(30 * time.Millisecond)
			handle.Stop()
			if _, err := handle.Join(); err != nil {
				t.Fatalf("Join: %v", err)
			}
			if got := exec.renewCount(); got != 1 {
				t.Fatalf("renew calls = %d, want 1 (no retries after permanent refusal)", got)
			}
			if called.Load() != 0 {
				t.Fatalf("OnLoginExpiring called %d times, want 0", called.Load())
			}
		})
	}
}

func TestWorkerLoginBackoffScheduleAndTransientProbeRetry(t *testing.T) {
	// Verify exponential backoff sequence: 1s -> 2s -> 4s -> 8s -> 16s -> 30s -> 30s.
	want := []time.Duration{
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		30 * time.Second,
		30 * time.Second,
	}
	var current time.Duration
	for index, expected := range want {
		current = nextLoginRetryBackoff(current, loginRetryInitialBackoff, loginRetryMaxBackoff)
		if current != expected {
			t.Fatalf("step %d: backoff = %s, want %s", index, current, expected)
		}
	}

	// Live keeper retry on transient initial probe errors (BUSY, REROUTE, flow store unavailable).
	transientErrors := []error{
		NativeError{Status: nativeStatusBusy, Value: map[string]any{"code": "busy", "retryable": true, "message": "BUSY"}},
		NativeError{Status: nativeStatusReroute, Value: map[string]any{"code": "reroute", "retryable": true, "message": "REROUTE"}},
		NativeError{Status: nativeStatusError, Value: []byte("ERR flow store unavailable")},
	}
	var drainTriggered atomic.Bool
	var eventCh = make(chan LoginExpiringEvent, 1)
	exec := &loginWorkerFakeExecutor{
		username: "w.transient",
		renewHandler: func(_ context.Context, call int, _ []any) (any, error) {
			if call <= len(transientErrors) {
				return nil, transientErrors[call-1]
			}
			return map[string]any{
				"username":          []byte("w.transient"),
				"expires_at_ms":     int64(5_000),
				"max_expires_at_ms": int64(5_000),
			}, nil
		},
	}
	keeper := newWorkerLoginKeeper(
		NewClientWithExecutor(exec),
		"w.transient",
		func(ev LoginExpiringEvent) { eventCh <- ev },
		nil,
		func() { drainTriggered.Store(true) },
		loginKeeperConfig{
			retryInitial: 2 * time.Millisecond,
			retryMax:     10 * time.Millisecond,
		},
	)
	keeper.start()
	defer keeper.stop()

	select {
	case ev := <-eventCh:
		if ev.Reason != "max_lifetime_reached" || ev.Username != "w.transient" {
			t.Fatalf("unexpected event: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for probe retry convergence (renewCalls=%d)", exec.renewCount())
	}
	if !drainTriggered.Load() {
		t.Fatal("expected drain to trigger")
	}
	if exec.renewCount() != len(transientErrors)+1 {
		t.Fatalf("renewCalls = %d, want %d", exec.renewCount(), len(transientErrors)+1)
	}
}

func TestWorkerLoginClockSkewTiersAndJitterMath(t *testing.T) {
	// Tier 1: server_now_ms / remaining_ms / ttl_ms with +10h wall clock skew.
	skewedWall := int64(1_800_000_000_000 + 10*3600*1000)
	serverNow := int64(1_800_000_000_000)
	k := &workerLoginKeeper{
		clock: loginClock{
			monoNowMs: func() int64 { return 1_000 },
			wallNowMs: func() int64 { return skewedWall },
			randFloat: func() float64 { return 0.5 }, // midpoint => 0.50
		},
	}
	maxExp := serverNow + 60_000
	delay := k.computeNextDelayLocked(TemporaryLoginRenewal{
		Username:       "w.1",
		ExpiresAtMs:    serverNow + 10_000,
		MaxExpiresAtMs: &maxExp,
		remainingMs:    10_000,
		hasRemainingMs: true,
	})
	if delay != 5_000*time.Millisecond {
		t.Fatalf("Tier 1 remaining_ms delay = %s, want 5s", delay)
	}

	// Jitter bounds: rng=0 -> 0.40, rng=0.999999 -> ~0.60.
	k.clock.randFloat = func() float64 { return 0.0 }
	if got := k.computeDelayFromRemainingMs(10_000, 60_000); got != 4_000*time.Millisecond {
		t.Fatalf("jitter low = %s, want 4s", got)
	}
	k.clock.randFloat = func() float64 { return 1.0 }
	if got := k.computeDelayFromRemainingMs(10_000, 60_000); got != 6_000*time.Millisecond {
		t.Fatalf("jitter high = %s, want 6s", got)
	}

	// Headroom clamp: headroomMs < delayMs -> max(100, min(delayMs, headroomMs)).
	if got := k.computeDelayFromRemainingMs(60_000, 2_500); got != 2_500*time.Millisecond {
		t.Fatalf("headroom clamp = %s, want 2.5s", got)
	}
	if got := k.computeDelayFromRemainingMs(60_000, 30); got != 100*time.Millisecond {
		t.Fatalf("tiny headroom clamp = %s, want 100ms", got)
	}

	// Tier 3: once offset is anchored, wall-clock NTP jump does NOT change delay.
	mono := int64(1_000)
	wall := serverNow + 24*3600*1000
	k3 := &workerLoginKeeper{
		clock: loginClock{
			monoNowMs: func() int64 { return mono },
			wallNowMs: func() int64 { return wall },
			randFloat: func() float64 { return 0.5 },
		},
	}
	k3.recordClockAnchorLocked(serverNow, mono, 0)
	mono = 3_000            // +2s monotonic
	wall -= 5 * 3600 * 1000 // huge NTP jump backward
	rem, ok := k3.remainingMsLocked(serverNow+10_000, serverNow+60_000)
	if !ok || rem != 8_000 {
		t.Fatalf("Tier 3 monotonic remainingMs = %d, ok=%v; want 8000, true", rem, ok)
	}

	// Tier 4: uncalibrated skewed wall clock falls back to min(10_000, max(1_000, max-exp)).
	k4 := &workerLoginKeeper{
		clock: loginClock{
			monoNowMs: func() int64 { return 1_000 },
			wallNowMs: func() int64 { return serverNow + 2*3600*1000 }, // 2h ahead => wallRem <= 0
			randFloat: func() float64 { return 0.5 },
		},
	}
	rem4, ok4 := k4.remainingMsLocked(serverNow+10_000, serverNow+50_000)
	if !ok4 || rem4 != 10_000 {
		t.Fatalf("Tier 4 skewed ahead fallback = %d, ok=%v; want 10000", rem4, ok4)
	}
	// Smaller headroom -> uses max(1_000, max-exp).
	rem4Small, _ := k4.remainingMsLocked(serverNow+10_000, serverNow+14_000)
	if rem4Small != 4_000 {
		t.Fatalf("Tier 4 small headroom fallback = %d, want 4000", rem4Small)
	}
	// Huge behind skew (> 7 days) -> also detected as proven skew!
	k4.clock.wallNowMs = func() int64 { return serverNow - 10*24*3600*1000 }
	rem4Behind, _ := k4.remainingMsLocked(serverNow+10_000, serverNow+50_000)
	if rem4Behind != 10_000 {
		t.Fatalf("Tier 4 skewed behind fallback = %d, want 10000", rem4Behind)
	}
}

func TestWorkerLoginTier2bFlowClaimReschedulesSoonerUnderSkew(t *testing.T) {
	// Simulate client wall clock 30 minutes BEHIND server clock:
	// On initial probe (uncalibrated TCP), Tier 4 thinks ~30m remain and schedules a long wait.
	// As soon as a Flow is claimed with lease_deadline_ms, Tier 2b calibrates exact server time
	// and reschedules the renewal immediately to run within ~150ms!
	serverNow := time.Now().UnixMilli()
	skewedWall := serverNow - 30*60*1000
	exp1 := serverNow + 300
	maxExp := serverNow + 30_000

	var renewCalls atomic.Int32
	secondRenew := make(chan struct{}, 1)
	exec := &loginWorkerFakeExecutor{
		username: "w.skew",
		renewHandler: func(_ context.Context, call int, _ []any) (any, error) {
			renewCalls.Add(1)
			if call == 1 {
				return map[string]any{
					"username":          []byte("w.skew"),
					"expires_at_ms":     exp1,
					"max_expires_at_ms": maxExp,
				}, nil
			}
			select {
			case secondRenew <- struct{}{}:
			default:
			}
			return map[string]any{
				"username":          []byte("w.skew"),
				"expires_at_ms":     maxExp,
				"max_expires_at_ms": maxExp,
			}, nil
		},
	}

	keeper := newWorkerLoginKeeper(
		NewClientWithExecutor(exec),
		"w.skew",
		nil,
		nil,
		func() {},
		loginKeeperConfig{
			clock: loginClock{
				monoNowMs: loginMonoNowMs,
				wallNowMs: func() int64 { return skewedWall },
				randFloat: func() float64 { return 0.5 },
			},
		},
	)
	keeper.start()
	defer keeper.stop()

	waitFor(t, "initial probe", func() bool { return renewCalls.Load() == 1 })
	// Without calibration it would sleep ~15s (clamped by headroom 29.7s).
	// Now observe a claimed Flow whose lease_deadline_ms reveals exact serverNow!
	keeper.observeClaimedFlows([]FlowRecord{{
		ID:  "flow-1",
		Raw: map[string]any{"lease_deadline_ms": serverNow + 30_000},
	}}, 30_000)

	select {
	case <-secondRenew:
	case <-time.After(1500 * time.Millisecond):
		t.Fatalf("Tier 2b Flow claim calibration did not reschedule renewal sooner (calls=%d)", renewCalls.Load())
	}
}

func TestWorkerLoginTier2aHTTPDateCalibration(t *testing.T) {
	// Server returns an HTTP Date header 10 hours in the future vs local wall clock.
	// HTTPExecutor records Date with 1000ms conservative margin; renewal should compute
	// remainingMs from the Date header, not local wall clock!
	fakeServerNow := time.Now().Add(10 * time.Hour).UTC().Truncate(time.Second)
	expMs := fakeServerNow.UnixMilli() + 2_200 // after -1000ms conservative margin => 1200ms remaining => ~600ms delay
	maxExpMs := fakeServerNow.UnixMilli() + 60_000

	var calls atomic.Int32
	secondCall := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Date", fakeServerNow.Format(http.TimeFormat))
		exp := expMs
		if n >= 2 {
			exp = maxExpMs
			select {
			case secondCall <- struct{}{}:
			default:
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"encoding": httpBinaryEncoding,
			"results": []any{
				map[string]any{
					"status": "ok",
					"value": map[string]any{
						"username":          "w.http",
						"expires_at_ms":     exp,
						"max_expires_at_ms": maxExpMs,
					},
				},
			},
		})
	}))
	defer server.Close()

	exec, err := NewHTTPExecutorFromURL(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = exec.Close() }()
	client := NewClientWithExecutor(exec)

	keeper := newWorkerLoginKeeper(client, "w.http", nil, nil, func() {}, loginKeeperConfig{})
	keeper.start()
	defer keeper.stop()

	select {
	case <-secondCall:
	case <-time.After(2 * time.Second):
		t.Fatalf("HTTP Date calibration did not trigger second renewal in time (calls=%d)", calls.Load())
	}
}

func TestWorkerLoginDrainsGracefullyAtMaxAndRecoversCallbackPanic(t *testing.T) {
	// Verify QueueWorker (Start and RunForever) and WorkflowWorker drain cleanly at MaxExpiresAtMs:
	// - stops claiming new Flows
	// - finishes already-held Flow cleanly
	// - fires OnLoginExpiring once with "max_lifetime_reached"
	// - recovers panic in OnLoginExpiring without disrupting drain!
	handlerStarted := make(chan struct{})
	releaseHandler := make(chan struct{})
	var eventCount atomic.Int32
	var gotEvent LoginExpiringEvent
	var eventMu sync.Mutex

	var batchDelivered atomic.Bool
	exec := &loginWorkerFakeExecutor{
		username: "w.drain",
		claimHandler: func(context.Context, []any) (any, error) {
			if batchDelivered.CompareAndSwap(false, true) {
				return []any{claimedRecord("job-in-flight", "lease-1", 1)}, nil
			}
			return []any{}, nil
		},
		renewHandler: func(_ context.Context, call int, _ []any) (any, error) {
			// Wait until handler is actively running so we prove drain lets held Flow finish!
			<-handlerStarted
			return map[string]any{
				"username":          []byte("w.drain"),
				"expires_at_ms":     int64(9_000),
				"max_expires_at_ms": int64(9_000),
			}, nil
		},
	}

	client := NewClientWithExecutor(exec)
	worker := NewQueueClient(client).Queue("mail").Worker("w1", func(_ context.Context, job FlowRecord) error {
		close(handlerStarted)
		<-releaseHandler
		return nil
	}, WorkerOptions{
		BatchSize: 1,
		OnLoginExpiring: func(ev LoginExpiringEvent) {
			eventMu.Lock()
			gotEvent = ev
			eventMu.Unlock()
			eventCount.Add(1)
			panic("user callback panic must be recovered")
		},
	})

	doneCh := make(chan struct {
		res QueueWorkerResult
		err error
	}, 1)
	go func() {
		res, err := worker.RunForever(context.Background(), 5*time.Millisecond)
		doneCh <- struct {
			res QueueWorkerResult
			err error
		}{res, err}
	}()

	waitFor(t, "OnLoginExpiring fired", func() bool { return eventCount.Load() == 1 })
	// Handler is still running; worker must NOT exit before held Flow completes!
	select {
	case out := <-doneCh:
		t.Fatalf("worker exited before held Flow finished: %+v, err=%v", out.res, out.err)
	case <-time.After(30 * time.Millisecond):
	}
	close(releaseHandler)

	select {
	case out := <-doneCh:
		if out.err != nil {
			t.Fatalf("RunForever returned err=%v, want clean nil exit", out.err)
		}
		if out.res.Completed != 1 {
			t.Fatalf("Completed = %d, want 1", out.res.Completed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RunForever did not exit after held Flow finished")
	}

	eventMu.Lock()
	ev := gotEvent
	eventMu.Unlock()
	if eventCount.Load() != 1 {
		t.Fatalf("OnLoginExpiring count = %d, want 1", eventCount.Load())
	}
	if ev.Username != "w.drain" || ev.Reason != "max_lifetime_reached" || ev.ExpiresAtMs != 9_000 || ev.MaxExpiresAtMs == nil || *ev.MaxExpiresAtMs != 9_000 {
		t.Fatalf("unexpected event: %+v", ev)
	}
}

func TestWorkerLoginRevokedAfterActiveTriggersDrainAndEvent(t *testing.T) {
	now := time.Now().UnixMilli()
	maxExp := now + 60_000
	var events []LoginExpiringEvent
	var mu sync.Mutex

	exec := &loginWorkerFakeExecutor{
		username: "w.revoked",
		renewHandler: func(_ context.Context, call int, _ []any) (any, error) {
			if call == 1 {
				return map[string]any{
					"username":          []byte("w.revoked"),
					"expires_at_ms":     now + 200,
					"max_expires_at_ms": maxExp,
					"remaining_ms":      int64(200),
				}, nil
			}
			return nil, NativeError{Status: nativeStatusAuth, Value: []byte("WRONGPASS invalid username-password pair or user is disabled.")}
		},
	}

	client := NewClientWithExecutor(exec)
	wf := NewWorkflowClient(client).Workflow("order", "queued")
	wf.State("queued", func(context.Context, WorkflowContext) (Outcome, error) {
		return CompleteWith("ok"), nil
	})
	handle := wf.Worker("wf-1", nil, WorkerOptions{
		OnLoginExpiring: func(ev LoginExpiringEvent) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		},
	}).Start(context.Background(), 5*time.Millisecond)

	_, err := handle.Join()
	if err != nil {
		t.Fatalf("WorkflowWorker Join after revocation drain = %v, want nil", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(events) != 1 {
		t.Fatalf("events = %+v, want 1", events)
	}
	if events[0].Reason != "revoked_or_expired" || events[0].Username != "w.revoked" {
		t.Fatalf("event = %+v, want revoked_or_expired for w.revoked", events[0])
	}
}

func TestWorkerLoginStopBoundsWaitAndLeaksNoGoroutines(t *testing.T) {
	before := runtime.NumGoroutine()
	started := make(chan struct{})
	exec := &loginWorkerFakeExecutor{
		username: "w.blocking",
		renewHandler: func(ctx context.Context, _ int, _ []any) (any, error) {
			select {
			case <-started:
			default:
				close(started)
			}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	client := NewClientWithExecutor(exec)
	worker := NewQueueClient(client).Queue("mail").Worker("w1", func(context.Context, FlowRecord) error {
		return nil
	}, WorkerOptions{})
	handle := worker.Start(context.Background(), time.Hour)
	<-started

	stopStart := time.Now()
	handle.Stop()
	if _, err := handle.Join(); err != nil {
		t.Fatalf("Join: %v", err)
	}
	if elapsed := time.Since(stopStart); elapsed > 250*time.Millisecond {
		t.Fatalf("stop took %s, want <= 250ms", elapsed)
	}
	// Give runtime a moment to settle stopped goroutines.
	waitFor(t, "goroutines settled", func() bool { return runtime.NumGoroutine() <= before+2 })
}

func TestNativeReconnectReRunsAuthAndStopsOnWrongPass(t *testing.T) {
	var authAttempts atomic.Int32
	var rejectAuth atomic.Bool

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				reader, writer := bufio.NewReader(c), bufio.NewWriter(c)
				for {
					frame, err := readNativeRequestFrame(reader)
					if err != nil {
						return
					}
					switch frame.opcode {
					case nativeOpHello:
						_ = writeNativeTestResponse(writer, frame, nativeStatusOK, map[string]any{"auth_required": true})
					case nativeOpAuth:
						authAttempts.Add(1)
						if rejectAuth.Load() {
							_ = writeNativeTestResponse(writer, frame, nativeStatusAuth, []byte("WRONGPASS invalid username-password pair or user is disabled."))
							return
						}
						_ = writeNativeTestResponse(writer, frame, nativeStatusOK, []byte("OK"))
					case nativeOpPing:
						if rejectAuth.Load() {
							// Simulate server dropping connection upon login revocation.
							return
						}
						_ = writeNativeTestResponse(writer, frame, nativeStatusOK, []byte("PONG"))
					default:
						_ = writeNativeTestResponse(writer, frame, nativeStatusError, []byte("ERR unsupported"))
					}
				}
			}(conn)
		}
	}()

	client := NewClient(listener.Addr().String(), WithNativeOptions(
		WithNativeCredentials("temp.user", "secret"),
		WithNativeReconnect(3),
		WithNativeHeartbeat(0, 0),
	))
	defer func() { _ = client.Close() }()

	if pong, err := client.Ping(context.Background()); err != nil || pong != "PONG" {
		t.Fatalf("initial PING = %q, %v", pong, err)
	}
	if got := authAttempts.Load(); got != 1 {
		t.Fatalf("initial authAttempts = %d, want 1", got)
	}

	// Simulate login revocation: server closes the existing connection on next request,
	// then rejects AUTH on reconnect.
	rejectAuth.Store(true)
	_, err = client.Ping(context.Background())
	if err == nil {
		t.Fatal("expected error when server closes revoked connection")
	}
	// The next call opens a new connection, re-runs AUTH, gets WRONGPASS, and must NOT
	// retry even though ReconnectMaxRetries is 3.
	_, err = client.Ping(context.Background())
	if err == nil || !strings.Contains(err.Error(), "WRONGPASS") {
		t.Fatalf("post-revoke reconnect PING err = %v, want WRONGPASS", err)
	}
	if got := authAttempts.Load(); got != 2 {
		t.Fatalf("post-revoke authAttempts = %d, want 2 (1 initial + 1 reconnect)", got)
	}
	if lostTheServer(err) {
		t.Fatalf("WRONGPASS must not be treated as retryable by worker recovery")
	}

	_ = listener.Close()
	wg.Wait()
}

func TestConfiguredUsernameExtractionAcrossExecutors(t *testing.T) {
	native := NewClient("127.0.0.1:6388", WithNativeOptions(WithNativeCredentials("w.native", "secret")))
	if got := native.configuredUsername(); got != "w.native" {
		t.Fatalf("NativeExecutor username = %q, want w.native", got)
	}

	httpClient, err := NewClientFromURL("https://127.0.0.1:8443", WithHTTPOptions(WithHTTPBasicAuth("w.http", "secret")))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = httpClient.Close() }()
	if got := httpClient.configuredUsername(); got != "w.http" {
		t.Fatalf("HTTPExecutor username = %q, want w.http", got)
	}

	topoURL, err := NewTopologyClientFromURLs([]string{"ferric://w.topo:secret@127.0.0.1:6388"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = topoURL.Close() }()
	if got := topoURL.configuredUsername(); got != "w.topo" {
		t.Fatalf("TopologyNativeExecutor URL username = %q, want w.topo", got)
	}

	topoOpt, err := NewTopologyClientFromURLs(
		[]string{"ferric://127.0.0.1:6388"},
		WithTopologyNativeOptions(WithNativeCredentials("w.topo.opt", "secret")),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = topoOpt.Close() }()
	if got := topoOpt.configuredUsername(); got != "w.topo.opt" {
		t.Fatalf("TopologyNativeExecutor option username = %q, want w.topo.opt", got)
	}

	ab := NewAutoBatchExecutor(native, AutoBatchOptions{})
	defer func() { _ = ab.Close() }()
	if got := NewClientWithExecutor(ab).configuredUsername(); got != "w.native" {
		t.Fatalf("AutoBatchExecutor username = %q, want w.native", got)
	}

	buf := NewBufferedExecutor(native)
	if got := NewClientWithExecutor(buf).configuredUsername(); got != "w.native" {
		t.Fatalf("BufferedExecutor username = %q, want w.native", got)
	}
}

func TestPushSubscriptionAutoSelfRenewalAndDrainAtMax(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()

	var renewCount atomic.Int32
	var unsubscribed atomic.Bool
	now := time.Now().UnixMilli()
	maxExp := now + 10_000

	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		reader, writer := bufio.NewReader(conn), bufio.NewWriter(conn)
		for {
			frame, err := readNativeRequestFrame(reader)
			if err != nil {
				return
			}
			switch frame.opcode {
			case nativeOpHello:
				hello := nativeHelloForTest()
				hello["auth_required"] = true
				hello["server_now_ms"] = now
				caps := hello["capabilities"].(map[string]any)
				codecs := caps["response_codecs"].(map[string]any)
				opcodes := codecs["compact_response_opcodes"].(map[string]any)
				opcodes["flow_push_batch_v1"] = []any{int64(nativeOpFlowPushBatch)}
				_ = writeNativeTestResponse(writer, frame, nativeStatusOK, hello)
			case nativeOpAuth:
				_ = writeNativeTestResponse(writer, frame, nativeStatusOK, []byte("OK"))
			case nativeOpFlowPushSubscribe:
				_ = writeNativeTestResponse(writer, frame, nativeStatusOK, []byte("OK"))
			case nativeOpFlowPushUnsubscribe:
				unsubscribed.Store(true)
				_ = writeNativeTestResponse(writer, frame, nativeStatusOK, []byte("OK"))
			case nativeOpCommandExec:
				n := renewCount.Add(1)
				exp := now + 200
				if n >= 2 {
					exp = maxExp
				}
				_ = writeNativeTestResponse(writer, frame, nativeStatusOK, map[string]any{
					"username":          []byte("push.w1"),
					"expires_at_ms":     exp,
					"max_expires_at_ms": maxExp,
					"remaining_ms":      int64(200),
				})
			default:
				_ = writeNativeTestResponse(writer, frame, nativeStatusOK, []byte("OK"))
			}
		}
	}()

	client := NewClient(listener.Addr().String(), WithNativeOptions(
		WithNativeCredentials("push.w1", "secret"),
		WithNativeHeartbeat(0, 0),
	))
	defer func() { _ = client.Close() }()

	eventCh := make(chan LoginExpiringEvent, 1)
	sub, err := client.OpenPushSubscription(context.Background(), PushSubscriptionOptions{
		Claim:          ClaimDueOptions{Type: "mail", Worker: "push-1", LeaseMS: 30_000},
		InitialCredits: 5,
		MaxBatch:       2,
		OnLoginExpiring: func(ev LoginExpiringEvent) {
			eventCh <- ev
		},
	})
	if err != nil {
		t.Fatalf("OpenPushSubscription: %v", err)
	}
	defer func() { _ = sub.Close(context.Background()) }()

	select {
	case ev := <-eventCh:
		if ev.Username != "push.w1" || ev.Reason != "max_lifetime_reached" {
			t.Fatalf("unexpected push LoginExpiringEvent: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for push OnLoginExpiring (renewCount=%d)", renewCount.Load())
	}

	// Next() must return ErrFlowPushClosed cleanly after drain.
	if _, err := sub.Next(context.Background()); err != ErrFlowPushClosed {
		t.Fatalf("sub.Next after expiry = %v, want ErrFlowPushClosed", err)
	}
	if !unsubscribed.Load() {
		t.Fatal("expected FLOW.PUSH.UNSUBSCRIBE to be sent on login expiry drain")
	}
	if renewCount.Load() < 2 {
		t.Fatalf("expected at least 2 ACL RENEW calls, got %d", renewCount.Load())
	}
}
