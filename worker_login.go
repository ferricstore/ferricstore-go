package ferricstore

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	loginRetryInitialBackoff   = 1 * time.Second
	loginRetryMaxBackoff       = 30 * time.Second
	loginRenewRPCTimeout       = 10 * time.Second
	loginStopWaitCap           = 250 * time.Millisecond
	loginReasonMaxLifetime     = "max_lifetime_reached"
	loginReasonRevokedOrExpire = "revoked_or_expired"
)

type loginKeeperConfig struct {
	clock        loginClock
	retryInitial time.Duration
	retryMax     time.Duration
}

type workerLoginKeeper struct {
	client       *Client
	username     string
	onExpiring   func(LoginExpiringEvent)
	logger       *slog.Logger
	onDrain      func()
	clock        loginClock
	retryInitial time.Duration
	retryMax     time.Duration

	ctx         context.Context
	cancel      context.CancelFunc
	done        chan struct{}
	reschedule  chan struct{}
	startOnce   sync.Once
	stopOnce    sync.Once
	triggerOnce sync.Once
	triggered   atomic.Bool

	mu                 sync.Mutex
	active             bool
	hasAnchor          bool
	anchorOffsetMs     int64
	anchorMarginMs     int64
	anchorMonoMs       int64
	anchorExact        bool
	expiresAtMs        int64
	maxExpiresAtMs     int64
	hasMaxExpiresAtMs  bool
	scheduledDueMonoMs int64
	hasScheduledDue    bool
}

func startWorkerLoginKeeper(
	client *Client,
	onExpiring func(LoginExpiringEvent),
	logger *slog.Logger,
	onDrain func(),
) *workerLoginKeeper {
	if client == nil {
		return nil
	}
	username := client.configuredUsername()
	if username == "" || username == "default" {
		return nil
	}
	keeper := newWorkerLoginKeeper(client, username, onExpiring, logger, onDrain, loginKeeperConfig{})
	keeper.start()
	return keeper
}

func newWorkerLoginKeeper(
	client *Client,
	username string,
	onExpiring func(LoginExpiringEvent),
	logger *slog.Logger,
	onDrain func(),
	cfg loginKeeperConfig,
) *workerLoginKeeper {
	clock := defaultLoginClock()
	if cfg.clock.monoNowMs != nil {
		clock.monoNowMs = cfg.clock.monoNowMs
	}
	if cfg.clock.wallNowMs != nil {
		clock.wallNowMs = cfg.clock.wallNowMs
	}
	if cfg.clock.randFloat != nil {
		clock.randFloat = cfg.clock.randFloat
	}
	retryInitial := cfg.retryInitial
	if retryInitial <= 0 {
		retryInitial = loginRetryInitialBackoff
	}
	retryMax := cfg.retryMax
	if retryMax <= 0 {
		retryMax = loginRetryMaxBackoff
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &workerLoginKeeper{
		client:       client,
		username:     username,
		onExpiring:   onExpiring,
		logger:       logger,
		onDrain:      onDrain,
		clock:        clock,
		retryInitial: retryInitial,
		retryMax:     retryMax,
		ctx:          ctx,
		cancel:       cancel,
		done:         make(chan struct{}),
		reschedule:   make(chan struct{}, 1),
	}
}

func (k *workerLoginKeeper) start() {
	if k == nil {
		return
	}
	k.startOnce.Do(func() {
		go k.run()
	})
}

func (k *workerLoginKeeper) stopAsync() {
	if k == nil {
		return
	}
	k.cancel()
}

func (k *workerLoginKeeper) stop() {
	if k == nil {
		return
	}
	k.stopOnce.Do(func() {
		k.cancel()
		timer := time.NewTimer(loginStopWaitCap)
		defer timer.Stop()
		select {
		case <-k.done:
		case <-timer.C:
		}
	})
}

func (k *workerLoginKeeper) isTriggered() bool {
	return k != nil && k.triggered.Load()
}

func (k *workerLoginKeeper) observeClaimedFlows(jobs []FlowRecord, leaseMS int64) {
	if k == nil || len(jobs) == 0 || leaseMS <= 0 {
		return
	}
	for _, job := range jobs {
		deadlineMs := flowLeaseDeadlineMs(job.Raw)
		if deadlineMs > leaseMS {
			k.observeServerClock(deadlineMs-leaseMS, 0)
			return
		}
	}
}

func (k *workerLoginKeeper) observeServerClock(serverNowMs, marginMs int64) {
	if k == nil || serverNowMs <= 0 {
		return
	}
	monoNow := k.clock.monoNowMs()
	k.mu.Lock()
	k.recordClockAnchorLocked(serverNowMs, monoNow, marginMs)
	if !k.active || !k.hasScheduledDue || !k.hasMaxExpiresAtMs {
		k.mu.Unlock()
		return
	}
	remainingMs, ok := k.remainingMsLocked(k.expiresAtMs, k.maxExpiresAtMs)
	if !ok {
		k.mu.Unlock()
		return
	}
	headroomMs := k.maxExpiresAtMs - k.expiresAtMs
	newDelay := k.computeDelayFromRemainingMs(remainingMs, headroomMs)
	newDueMonoMs := monoNow + newDelay.Milliseconds()
	shouldSignal := newDueMonoMs < k.scheduledDueMonoMs
	if shouldSignal {
		k.scheduledDueMonoMs = newDueMonoMs
	}
	k.mu.Unlock()
	if shouldSignal {
		select {
		case k.reschedule <- struct{}{}:
		default:
		}
	}
}

func (k *workerLoginKeeper) run() {
	defer close(k.done)

	// Phase 1: initial probe until active, permanently refused, or stopped.
	var delay time.Duration
	var probeBackoff time.Duration
	for {
		if k.ctx.Err() != nil {
			return
		}
		renewal, err := k.renewOnce()
		if k.ctx.Err() != nil {
			return
		}
		if err == nil {
			if renewal.MaxExpiresAtMs == nil {
				return
			}
			k.mu.Lock()
			k.active = true
			k.expiresAtMs = renewal.ExpiresAtMs
			k.maxExpiresAtMs = *renewal.MaxExpiresAtMs
			k.hasMaxExpiresAtMs = true
			reachedMax := renewal.ExpiresAtMs >= *renewal.MaxExpiresAtMs
			if !reachedMax {
				delay = k.computeNextDelayLocked(*renewal)
				k.scheduledDueMonoMs = k.clock.monoNowMs() + delay.Milliseconds()
				k.hasScheduledDue = true
			}
			k.mu.Unlock()
			if reachedMax {
				k.triggerDrainAndNotify(loginReasonMaxLifetime)
				return
			}
			break
		}
		if k.client.isClosed() || !isTransientLoginError(err) {
			return
		}
		probeBackoff = nextLoginRetryBackoff(probeBackoff, k.retryInitial, k.retryMax)
		if !k.sleepDuration(probeBackoff) {
			return
		}
	}

	// Phase 2: active renewal loop.
	var retryBackoff time.Duration
	for {
		if !k.waitForScheduledRenewal(delay) {
			return
		}
		renewal, err := k.renewOnce()
		if k.ctx.Err() != nil {
			return
		}
		if err == nil {
			retryBackoff = 0
			if renewal.MaxExpiresAtMs == nil {
				return
			}
			k.mu.Lock()
			k.expiresAtMs = renewal.ExpiresAtMs
			k.maxExpiresAtMs = *renewal.MaxExpiresAtMs
			k.hasMaxExpiresAtMs = true
			reachedMax := renewal.ExpiresAtMs >= *renewal.MaxExpiresAtMs
			if !reachedMax {
				delay = k.computeNextDelayLocked(*renewal)
				k.scheduledDueMonoMs = k.clock.monoNowMs() + delay.Milliseconds()
				k.hasScheduledDue = true
			} else {
				k.hasScheduledDue = false
			}
			k.mu.Unlock()
			if reachedMax {
				k.triggerDrainAndNotify(loginReasonMaxLifetime)
				return
			}
			continue
		}
		if k.client.isClosed() {
			return
		}
		if isAuthOrRevokedLoginError(err) {
			k.triggerDrainAndNotify(loginReasonRevokedOrExpire)
			return
		}
		if !isTransientLoginError(err) {
			workerLogger(k.logger).Warn("ferricstore: stopping temporary login renewal after permanent refusal",
				"username", k.username, "reason", loginPermanentErrorReason(err))
			return
		}
		retryBackoff = nextLoginRetryBackoff(retryBackoff, k.retryInitial, k.retryMax)
		delay = retryBackoff
		k.mu.Lock()
		k.hasScheduledDue = false
		k.mu.Unlock()
	}
}

func (k *workerLoginKeeper) renewOnce() (*TemporaryLoginRenewal, error) {
	rpcCtx, cancel := context.WithTimeout(k.ctx, loginRenewRPCTimeout)
	defer cancel()
	return k.client.RenewTemporaryLogin(rpcCtx, k.username, maxTemporaryLoginTTLSeconds)
}

func (k *workerLoginKeeper) sleepDuration(d time.Duration) bool {
	if d <= 0 {
		return k.ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-k.ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (k *workerLoginKeeper) waitForScheduledRenewal(initialDelay time.Duration) bool {
	if initialDelay <= 0 {
		return k.ctx.Err() == nil
	}
	timer := time.NewTimer(initialDelay)
	defer timer.Stop()
	for {
		select {
		case <-k.ctx.Done():
			return false
		case <-timer.C:
			k.mu.Lock()
			k.hasScheduledDue = false
			k.mu.Unlock()
			return true
		case <-k.reschedule:
			k.mu.Lock()
			hasDue := k.hasScheduledDue
			dueMonoMs := k.scheduledDueMonoMs
			k.mu.Unlock()
			if !hasDue {
				continue
			}
			remainingMs := dueMonoMs - k.clock.monoNowMs()
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			if remainingMs <= 0 {
				k.mu.Lock()
				k.hasScheduledDue = false
				k.mu.Unlock()
				return k.ctx.Err() == nil
			}
			timer.Reset(time.Duration(remainingMs) * time.Millisecond)
		}
	}
}

func (k *workerLoginKeeper) triggerDrainAndNotify(reason string) {
	k.triggerOnce.Do(func() {
		k.triggered.Store(true)
		k.mu.Lock()
		ev := LoginExpiringEvent{
			Username:    k.username,
			ExpiresAtMs: k.expiresAtMs,
			Reason:      reason,
		}
		if k.hasMaxExpiresAtMs {
			maxCopy := k.maxExpiresAtMs
			ev.MaxExpiresAtMs = &maxCopy
		}
		k.mu.Unlock()

		if k.onDrain != nil {
			k.onDrain()
		}
		if k.onExpiring != nil {
			func() {
				defer func() {
					if recovered := recover(); recovered != nil {
						workerLogger(k.logger).Error("ferricstore: OnLoginExpiring callback panicked",
							"username", k.username, "reason", reason, "panic", recovered)
					}
				}()
				k.onExpiring(ev)
			}()
		}
	})
}

func nextLoginRetryBackoff(current, initial, maximum time.Duration) time.Duration {
	if current <= 0 {
		return initial
	}
	next := current * 2
	if next > maximum {
		return maximum
	}
	return next
}

func isAuthOrRevokedLoginError(err error) bool {
	if err == nil {
		return false
	}
	if native, ok := nativeErrorValue(err); ok {
		if native.Status == nativeStatusAuth || native.Status == nativeStatusNoPerm {
			return true
		}
	}
	var httpErr *HTTPError
	if errors.As(err, &httpErr) && httpErr != nil {
		if httpErr.StatusCode == http.StatusUnauthorized || httpErr.StatusCode == http.StatusForbidden {
			return true
		}
		switch strings.ToLower(httpErr.Code) {
		case "unauthenticated", "noauth", "wrongpass", "noperm", "auth":
			return true
		}
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "noauth") ||
		strings.Contains(lower, "wrongpass") ||
		strings.Contains(lower, "no temporary login") ||
		strings.Contains(lower, "noperm")
}

func isTransientLoginError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	if isAuthOrRevokedLoginError(err) {
		return false
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "unknown subcommand") ||
		strings.Contains(lower, "unknown command") ||
		strings.Contains(lower, "cluster.upgrade finalize") ||
		strings.Contains(lower, "format level") {
		return false
	}
	if lostTheServer(err) {
		return true
	}
	return strings.Contains(lower, "busy") ||
		strings.Contains(lower, "reroute") ||
		strings.Contains(lower, "flow store unavailable")
}

// loginPermanentErrorReason maps a permanent renewal error to a fixed label so
// raw transport or client errors (which might carry request metadata) are never
// written directly to logs.
func loginPermanentErrorReason(err error) string {
	if err == nil {
		return "none"
	}
	if errors.Is(err, context.Canceled) {
		return "context_canceled"
	}
	lower := strings.ToLower(err.Error())
	switch {
	case strings.Contains(lower, "unknown subcommand"), strings.Contains(lower, "unknown command"):
		return "unsupported_server"
	case strings.Contains(lower, "cluster.upgrade finalize"), strings.Contains(lower, "format level"):
		return "upgrade_not_finalized"
	default:
		return "server_refused"
	}
}
