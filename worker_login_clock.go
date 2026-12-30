package ferricstore

import (
	"math/rand/v2"
	"net/http"
	"time"
)

const (
	loginMinDelayMs           = int64(100)
	loginHTTPDateMarginMs     = int64(1_000)
	loginSkewFallbackMinMs    = int64(1_000)
	loginSkewFallbackMaxMs    = int64(10_000)
	loginJitterBaseFraction   = 0.40
	loginJitterSpreadFraction = 0.20
)

var loginMonoEpoch = time.Now()

func loginMonoNowMs() int64 {
	return time.Since(loginMonoEpoch).Milliseconds()
}

type serverClockObservation struct {
	serverNowMs int64
	monoMs      int64
	marginMs    int64
	valid       bool
}

type configuredUsernameProvider interface {
	configuredUsername() string
}

type serverClockProvider interface {
	latestServerClock() (serverClockObservation, bool)
}

func (c *Client) configuredUsername() string {
	if c == nil || c.exec == nil {
		return ""
	}
	if provider, ok := c.exec.(configuredUsernameProvider); ok {
		return provider.configuredUsername()
	}
	return ""
}

func (c *Client) needsWorkerLoginKeeper() bool {
	username := c.configuredUsername()
	return username != "" && username != "default"
}

func (c *Client) latestServerClock() (serverClockObservation, bool) {
	if c == nil || c.exec == nil {
		return serverClockObservation{}, false
	}
	if provider, ok := c.exec.(serverClockProvider); ok {
		return provider.latestServerClock()
	}
	return serverClockObservation{}, false
}

func (e *NativeExecutor) configuredUsername() string {
	if e == nil {
		return ""
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.opts.Username
}

func (e *NativeExecutor) latestServerClock() (serverClockObservation, bool) {
	if e == nil {
		return serverClockObservation{}, false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.serverClock, e.serverClock.valid
}

func (e *HTTPExecutor) configuredUsername() string {
	if e == nil {
		return ""
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if !e.opts.basicSet {
		return ""
	}
	return e.opts.username
}

func (e *HTTPExecutor) recordServerDate(dateHeader string) {
	if e == nil || dateHeader == "" {
		return
	}
	parsed, err := http.ParseTime(dateHeader)
	if err != nil {
		return
	}
	obs := serverClockObservation{
		serverNowMs: parsed.UnixMilli(),
		monoMs:      loginMonoNowMs(),
		marginMs:    loginHTTPDateMarginMs,
		valid:       true,
	}
	e.clockMu.Lock()
	e.serverClock = obs
	e.clockMu.Unlock()
}

func (e *HTTPExecutor) latestServerClock() (serverClockObservation, bool) {
	if e == nil {
		return serverClockObservation{}, false
	}
	e.clockMu.Lock()
	defer e.clockMu.Unlock()
	return e.serverClock, e.serverClock.valid
}

func (e *TopologyNativeExecutor) configuredUsername() string {
	if e == nil {
		return ""
	}
	e.mu.Lock()
	nativeOpts := append([]NativeOption(nil), e.nativeOptions...)
	seedURLs := append([]string(nil), e.seedURLs...)
	e.mu.Unlock()

	probe := NativeOptions{}
	applyNativeOptions(&probe, nativeOpts...)
	if probe.credentialsSet || probe.Username != "" {
		return probe.Username
	}
	for _, raw := range seedURLs {
		parsed, err := parseFerricURL(raw)
		if err == nil && parsed.CredentialsSet && parsed.Username != "" {
			return parsed.Username
		}
	}
	return ""
}

func (e *TopologyNativeExecutor) latestServerClock() (serverClockObservation, bool) {
	if e == nil {
		return serverClockObservation{}, false
	}
	e.mu.Lock()
	adapters := make([]*NativeExecutor, 0, len(e.adapters))
	for _, adapter := range e.adapters {
		adapters = append(adapters, adapter)
	}
	e.mu.Unlock()
	var best serverClockObservation
	for _, adapter := range adapters {
		obs, ok := adapter.latestServerClock()
		if !ok {
			continue
		}
		if !best.valid || obs.monoMs > best.monoMs {
			best = obs
		}
	}
	return best, best.valid
}

func (e *AutoBatchExecutor) configuredUsername() string {
	if e == nil || e.client == nil {
		return ""
	}
	return e.client.configuredUsername()
}

func (e *AutoBatchExecutor) latestServerClock() (serverClockObservation, bool) {
	if e == nil || e.client == nil {
		return serverClockObservation{}, false
	}
	return e.client.latestServerClock()
}

func (e *BufferedExecutor) configuredUsername() string {
	if e == nil || e.client == nil {
		return ""
	}
	return e.client.configuredUsername()
}

func (e *BufferedExecutor) latestServerClock() (serverClockObservation, bool) {
	if e == nil || e.client == nil {
		return serverClockObservation{}, false
	}
	return e.client.latestServerClock()
}

type loginClock struct {
	monoNowMs func() int64
	wallNowMs func() int64
	randFloat func() float64
}

func defaultLoginClock() loginClock {
	return loginClock{
		monoNowMs: loginMonoNowMs,
		wallNowMs: func() int64 { return time.Now().UnixMilli() },
		randFloat: rand.Float64,
	}
}

func flowLeaseDeadlineMs(raw map[string]any) int64 {
	if len(raw) == 0 {
		return 0
	}
	for _, key := range []string{"lease_expires_at_ms", "lease_deadline_ms"} {
		if value, ok := raw[key]; ok && value != nil {
			if ms, err := topologyInteger(value, key); err == nil && ms > 0 {
				return ms
			}
		}
	}
	return 0
}

func (k *workerLoginKeeper) recordClockAnchorLocked(serverNowMs, monoMs, marginMs int64) {
	exact := marginMs == 0
	if k.hasAnchor && k.anchorExact && !exact {
		return
	}
	if k.hasAnchor && k.anchorExact == exact && monoMs < k.anchorMonoMs {
		return
	}
	k.hasAnchor = true
	k.anchorOffsetMs = serverNowMs - monoMs
	k.anchorMarginMs = marginMs
	k.anchorMonoMs = monoMs
	k.anchorExact = exact
}

func (k *workerLoginKeeper) absorbTransportClockLocked() {
	if k.client == nil {
		return
	}
	obs, ok := k.client.latestServerClock()
	if !ok || obs.serverNowMs <= 0 {
		return
	}
	k.recordClockAnchorLocked(obs.serverNowMs, obs.monoMs, obs.marginMs)
}

func (k *workerLoginKeeper) computeNextDelayLocked(renewal TemporaryLoginRenewal) time.Duration {
	monoNow := k.clock.monoNowMs()
	var remainingMs int64
	hasTier1 := false
	switch {
	case renewal.hasRemainingMs:
		remainingMs = renewal.remainingMs
		k.recordClockAnchorLocked(renewal.ExpiresAtMs-remainingMs, monoNow, 0)
		hasTier1 = true
	case renewal.hasServerNowMs:
		k.recordClockAnchorLocked(renewal.serverNowMs, monoNow, 0)
		remainingMs = renewal.ExpiresAtMs - renewal.serverNowMs
		hasTier1 = true
	case renewal.hasTTLMs:
		remainingMs = renewal.ttlMs
		k.recordClockAnchorLocked(renewal.ExpiresAtMs-remainingMs, monoNow, 0)
		hasTier1 = true
	}
	if !hasTier1 {
		k.absorbTransportClockLocked()
		var maxExp int64
		if renewal.MaxExpiresAtMs != nil {
			maxExp = *renewal.MaxExpiresAtMs
		}
		remainingMs, _ = k.remainingMsLocked(renewal.ExpiresAtMs, maxExp)
	}
	var headroomMs int64
	if renewal.MaxExpiresAtMs != nil {
		headroomMs = *renewal.MaxExpiresAtMs - renewal.ExpiresAtMs
	}
	return k.computeDelayFromRemainingMs(remainingMs, headroomMs)
}

func (k *workerLoginKeeper) remainingMsLocked(expiresAtMs, maxExpiresAtMs int64) (int64, bool) {
	if k.hasAnchor {
		serverNowMs := k.clock.monoNowMs() + k.anchorOffsetMs + k.anchorMarginMs
		return expiresAtMs - serverNowMs, true
	}
	wallRem := expiresAtMs - k.clock.wallNowMs()
	if wallRem > 0 && wallRem <= maxTemporaryLoginTTLMs {
		return wallRem, true
	}
	headroom := maxExpiresAtMs - expiresAtMs
	return min(loginSkewFallbackMaxMs, max(loginSkewFallbackMinMs, headroom)), true
}

func (k *workerLoginKeeper) computeDelayFromRemainingMs(remainingMs, headroomMs int64) time.Duration {
	if remainingMs <= 0 {
		return time.Duration(loginMinDelayMs) * time.Millisecond
	}
	r := k.clock.randFloat()
	if r < 0 {
		r = 0
	} else if r > 1 {
		r = 1
	}
	delayMs := int64(float64(remainingMs) * (loginJitterBaseFraction + r*loginJitterSpreadFraction))
	if headroomMs > 0 && headroomMs < delayMs {
		delayMs = headroomMs
	}
	if delayMs < loginMinDelayMs {
		delayMs = loginMinDelayMs
	}
	return time.Duration(delayMs) * time.Millisecond
}
