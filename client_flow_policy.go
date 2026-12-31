package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// InstallPolicy is another name for [Client.SetPolicy].
//
//	_, err := client.InstallPolicy(ctx, "email", ferricstore.PolicyOptions{
//		Retry: &ferricstore.RetryPolicy{MaxRetries: 8},
//	})
func (c *Client) InstallPolicy(ctx context.Context, flowType string, opt PolicyOptions) (PolicySnapshot, error) {
	return c.SetPolicy(ctx, flowType, opt)
}

// InstallRetryPolicy sets only how a type is retried: retry for all of it, and
// states for single states. nil leaves that part as it is.
//
//	_, err := client.InstallRetryPolicy(ctx, "payment",
//		&ferricstore.RetryPolicy{MaxRetries: 5, BaseMS: 2_000},
//		map[string]ferricstore.RetryPolicy{
//			"refund": {MaxRetries: 20, ExhaustedTo: "needs_help"},
//		})
func (c *Client) InstallRetryPolicy(ctx context.Context, flowType string, retry *RetryPolicy, states map[string]RetryPolicy) (PolicySnapshot, error) {
	return c.SetPolicy(ctx, flowType, PolicyOptions{Retry: retry, States: states})
}

// SetPolicy says how all Flows of a type behave: their retries, their time
// limits, which states run in order and what can be searched. Call it once,
// when you deploy. What the options leave out stays as it is, unless Replace is
// true.
//
//	policy, err := client.SetPolicy(ctx, "payment", ferricstore.PolicyOptions{
//		Retry: &ferricstore.RetryPolicy{
//			MaxRetries:  5,
//			BaseMS:      2_000,
//			MaxMS:       60_000,
//			ExhaustedTo: "needs_help", // a person looks at it instead of losing it
//		},
//	})
//	if err != nil {
//		return err
//	}
//	fmt.Println("policy generation", policy.Generation)
//
// It returns the policy as it now is. With ExpectedGeneration, a policy that
// somebody else changed gives an error that matches [ErrStalePolicyGeneration]:
// read it again with [Client.PolicyGet] and decide.
//
// Combining RetentionTTLMS or HistoryMaxEvents with MaxRunning or MaxReleases
// sends the structured typed map form to ferricstore2.
func (c *Client) SetPolicy(ctx context.Context, flowType string, opt PolicyOptions) (PolicySnapshot, error) {
	opt = canonicalizePolicyMetadataKeys(opt)
	if err := validatePolicyOptions(flowType, opt); err != nil {
		return PolicySnapshot{}, err
	}
	args := []any{"FLOW.POLICY.SET", flowType}
	appendBoolPtr(&args, "REPLACE", opt.Replace)
	appendInt64Ptr(&args, "EXPECTED_GENERATION", opt.ExpectedGeneration)
	if err := appendFlowMaxActiveMS(&args, opt.MaxActiveMS); err != nil {
		return PolicySnapshot{}, err
	}
	appendInt64Ptr(&args, "MAX_RELEASES", opt.MaxReleases)
	if opt.IndexedAttributes != nil {
		appendOpt(&args, "INDEXED_ATTRIBUTES", opt.IndexedAttributes)
	}
	if opt.IndexedStateMeta != "" || opt.IndexedStateMetaSet {
		args = append(args, "INDEXED_STATE_META", opt.IndexedStateMeta)
	}
	if opt.Archive != "" {
		args = append(args, "ARCHIVE", opt.Archive)
	} else if opt.ClearArchive {
		args = append(args, "ARCHIVE", "NONE")
	}
	appendPolicyRetention(&args, opt.RetentionTTLMS, opt.HistoryMaxEvents)
	if opt.Retry != nil {
		appendRetryPolicy(&args, *opt.Retry)
	}
	for _, state := range sortedKeys(opt.States) {
		policy := opt.States[state]
		args = append(args, "STATE", state)
		appendRetryPolicy(&args, policy)
	}
	for _, state := range sortedKeys(opt.StatePolicies) {
		policy := opt.StatePolicies[state]
		args = append(args, "STATE", state)
		if policy.Mode != "" {
			mode, err := flowStateModeCommandToken(policy.Mode)
			if err != nil {
				return PolicySnapshot{}, err
			}
			appendOpt(&args, "MODE", mode)
		}
		appendPolicyRetention(&args, policy.RetentionTTLMS, policy.HistoryMaxEvents)
		if policy.Retry != nil {
			appendRetryPolicy(&args, *policy.Retry)
		}
		if policy.MaxRunning != 0 {
			args = append(args, "GOVERNANCE", map[string]any{
				"limits": map[string]any{"running": map[string]any{"limit": policy.MaxRunning}},
			})
		}
	}
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		if opt.Archive != "" || opt.ClearArchive {
			err = wrapFlowArchivePolicyError(err)
		}
		return PolicySnapshot{}, policySetError(flowType, opt.ExpectedGeneration, err)
	}
	snapshot, err := decodePolicySnapshot(value, flowType, "")
	if err != nil {
		return PolicySnapshot{}, err
	}
	if err := validateAppliedPolicy(snapshot.Raw, opt); err != nil {
		return PolicySnapshot{}, err
	}
	return snapshot, nil
}

func canonicalizePolicyMetadataKeys(opt PolicyOptions) PolicyOptions {
	if opt.IndexedAttributes != nil {
		normalized := make([]string, 0, len(opt.IndexedAttributes))
		seen := make(map[string]struct{}, len(opt.IndexedAttributes))
		for _, name := range opt.IndexedAttributes {
			name = canonicalFlowMetadataKey(name)
			if _, duplicate := seen[name]; duplicate {
				continue
			}
			seen[name] = struct{}{}
			normalized = append(normalized, name)
		}
		opt.IndexedAttributes = normalized
	}
	opt.IndexedStateMeta = canonicalFlowMetadataKey(opt.IndexedStateMeta)
	return opt
}

func validateAppliedPolicy(policy map[string]any, opt PolicyOptions) error {
	if err := validateAppliedRetention(policy["retention"], opt.RetentionTTLMS, opt.HistoryMaxEvents, "type"); err != nil {
		return err
	}
	if opt.MaxActiveMS == nil && opt.MaxReleases == nil && opt.Retry == nil && len(opt.States) == 0 && len(opt.StatePolicies) == 0 && opt.IndexedAttributes == nil && opt.IndexedStateMeta == "" && !opt.IndexedStateMetaSet && opt.Archive == "" && !opt.ClearArchive {
		return nil
	}
	if opt.Archive != "" {
		raw, exists := policy["archive"]
		if !exists || asString(raw) != opt.Archive {
			return fmt.Errorf("FLOW.POLICY.SET response omitted archive class %q", opt.Archive)
		}
	} else if opt.ClearArchive {
		if raw, exists := policy["archive"]; exists && raw != nil && asString(raw) != "" {
			return fmt.Errorf("FLOW.POLICY.SET response retained archive class %q after ClearArchive", asString(raw))
		}
	}
	if opt.IndexedAttributes != nil {
		raw, exists := policy["indexed_attributes"]
		if !exists {
			return errors.New("FLOW.POLICY.SET response omitted indexed attributes")
		}
		actual := stringList(raw)
		if !slices.Equal(actual, opt.IndexedAttributes) {
			return fmt.Errorf("FLOW.POLICY.SET response omitted indexed attributes: got %v, want %v", actual, opt.IndexedAttributes)
		}
	}
	if opt.IndexedStateMeta != "" || opt.IndexedStateMetaSet {
		raw, exists := policy["indexed_state_meta"]
		if !exists || asString(raw) != opt.IndexedStateMeta {
			return fmt.Errorf("FLOW.POLICY.SET response omitted indexed state metadata %q", opt.IndexedStateMeta)
		}
	}
	if opt.Retry != nil {
		if err := validateAppliedRetryPolicy(policy["retry"], *opt.Retry, "type"); err != nil {
			return err
		}
	}
	if opt.MaxActiveMS != nil {
		actual, exists := policy["max_active_ms"]
		if !exists {
			return errors.New("FLOW.POLICY.SET response omitted max_active_ms")
		}
		if err := validateAppliedMaxActiveMS(actual, opt.MaxActiveMS); err != nil {
			return err
		}
	}
	if opt.MaxReleases != nil {
		actual, err := responseInt64(policy["max_releases"], nil)
		if err != nil || actual != *opt.MaxReleases {
			return fmt.Errorf("FLOW.POLICY.SET response omitted max_releases %d", *opt.MaxReleases)
		}
	}

	if len(opt.States) == 0 && len(opt.StatePolicies) == 0 {
		return nil
	}
	statesValue, exists := policy["states"]
	if !exists || statesValue == nil {
		return errors.New("FLOW.POLICY.SET response omitted state policy updates")
	}
	states, err := appliedPolicyMap(statesValue)
	if err != nil {
		return fmt.Errorf("FLOW.POLICY.SET returned invalid state policies: %w", err)
	}
	for state, expected := range opt.States {
		stateValue, exists := states[state]
		if !exists {
			return fmt.Errorf("FLOW.POLICY.SET response omitted state policy %q", state)
		}
		statePolicy, err := appliedPolicyMap(stateValue)
		if err != nil {
			return fmt.Errorf("FLOW.POLICY.SET returned invalid state policy %q: %w", state, err)
		}
		if err := validateAppliedRetryPolicy(statePolicy["retry"], expected, "state "+state); err != nil {
			return err
		}
	}
	for state, expected := range opt.StatePolicies {
		scope := "state " + state
		stateValue, exists := states[state]
		if !exists {
			return fmt.Errorf("FLOW.POLICY.SET response omitted state policy %q", state)
		}
		statePolicy, err := appliedPolicyMap(stateValue)
		if err != nil {
			return fmt.Errorf("FLOW.POLICY.SET returned invalid state policy %q: %w", state, err)
		}
		if expected.Mode != "" && !strings.EqualFold(asString(statePolicy["mode"]), string(expected.Mode)) {
			return fmt.Errorf("FLOW.POLICY.SET response omitted state policy %q mode %s", state, expected.Mode)
		}
		if expected.Retry != nil {
			if err := validateAppliedRetryPolicy(statePolicy["retry"], *expected.Retry, scope); err != nil {
				return err
			}
		}
		if err := validateAppliedRetention(
			statePolicy["retention"], expected.RetentionTTLMS, expected.HistoryMaxEvents, scope,
		); err != nil {
			return err
		}
		if err := validateAppliedMaxRunning(statePolicy["governance"], expected.MaxRunning, state); err != nil {
			return err
		}
	}
	return nil
}

func validateAppliedRetention(value any, ttlMS, historyMaxEvents int64, scope string) error {
	if ttlMS == 0 && historyMaxEvents == 0 {
		return nil
	}
	retention, err := appliedPolicyMap(value)
	if err != nil {
		return fmt.Errorf("FLOW.POLICY.SET response omitted %s retention: %w", scope, err)
	}
	if ttlMS != 0 && asInt64(retention["ttl_ms"]) != ttlMS {
		return fmt.Errorf("FLOW.POLICY.SET response omitted %s retention ttl_ms %d", scope, ttlMS)
	}
	if historyMaxEvents != 0 && asInt64(retention["history_max_events"]) != historyMaxEvents {
		return fmt.Errorf("FLOW.POLICY.SET response omitted %s history_max_events %d", scope, historyMaxEvents)
	}
	return nil
}

func validateAppliedMaxRunning(value any, expected int64, state string) error {
	if expected == 0 {
		return nil
	}
	for _, field := range []string{"limits", "running", "limit"} {
		value = nativeErrorField(value, field)
	}
	if asInt64(value) != expected {
		return fmt.Errorf("FLOW.POLICY.SET response omitted state %q running limit %d", state, expected)
	}
	return nil
}

// decodePolicySnapshot already normalizes native maps. The fallback retains
// compatibility with pair-array nested maps without copying the common map
// representation a second time.
func appliedPolicyMap(value any) (map[string]any, error) {
	if mapping, ok := value.(map[string]any); ok {
		return mapping, nil
	}
	return nativeMap(value)
}

func validateAppliedMaxActiveMS(actual, expected any) error {
	canonical, err := canonicalFlowMaxActiveMS(expected)
	if err != nil {
		return err
	}
	if canonical == FlowMaxActiveInfinity {
		if actual == nil || strings.EqualFold(asString(actual), FlowMaxActiveInfinity) {
			return nil
		}
		return fmt.Errorf("FLOW.POLICY.SET response omitted max_active_ms infinity")
	}
	value, err := responseInt64(actual, nil)
	if err != nil || value != canonical.(int64) {
		return fmt.Errorf("FLOW.POLICY.SET response omitted max_active_ms %d", canonical)
	}
	return nil
}

func validateAppliedRetryPolicy(value any, expected RetryPolicy, scope string) error {
	if expected.MaxRetries == 0 && !expected.MaxRetriesSet && expected.Backoff == "" && expected.BaseMS == 0 && !expected.BaseMSSet && expected.MaxMS == 0 && !expected.MaxMSSet && expected.JitterPct == 0 && !expected.JitterPctSet && expected.ExhaustedTo == "" {
		return nil
	}
	retry, err := appliedPolicyMap(value)
	if err != nil {
		return fmt.Errorf("FLOW.POLICY.SET response omitted %s retry policy: %w", scope, err)
	}
	if expected.MaxRetries != 0 || expected.MaxRetriesSet {
		if err := validateAppliedPolicyInteger(retry, "max_retries", int64(expected.MaxRetries), scope); err != nil {
			return err
		}
	}
	if expected.ExhaustedTo != "" && asString(retry["exhausted_to"]) != expected.ExhaustedTo {
		return fmt.Errorf("FLOW.POLICY.SET response omitted %s retry exhausted_to %q", scope, expected.ExhaustedTo)
	}
	if expected.Backoff == "" && expected.BaseMS == 0 && !expected.BaseMSSet && expected.MaxMS == 0 && !expected.MaxMSSet && expected.JitterPct == 0 && !expected.JitterPctSet {
		return nil
	}
	backoff, err := appliedPolicyMap(retry["backoff"])
	if err != nil {
		return fmt.Errorf("FLOW.POLICY.SET response omitted %s retry backoff: %w", scope, err)
	}
	if expected.Backoff != "" && !strings.EqualFold(asString(backoff["kind"]), expected.Backoff) {
		return fmt.Errorf("FLOW.POLICY.SET response omitted %s retry backoff %q", scope, expected.Backoff)
	}
	if expected.BaseMS != 0 || expected.BaseMSSet {
		if err := validateAppliedPolicyInteger(backoff, "base_ms", expected.BaseMS, scope); err != nil {
			return err
		}
	}
	if expected.MaxMS != 0 || expected.MaxMSSet {
		if err := validateAppliedPolicyInteger(backoff, "max_ms", expected.MaxMS, scope); err != nil {
			return err
		}
	}
	if expected.JitterPct != 0 || expected.JitterPctSet {
		if err := validateAppliedPolicyInteger(backoff, "jitter_pct", int64(expected.JitterPct), scope); err != nil {
			return err
		}
	}
	return nil
}

func validateAppliedPolicyInteger(values map[string]any, field string, expected int64, scope string) error {
	actual, err := responseInt64(values[field], nil)
	if err != nil || actual != expected {
		return fmt.Errorf("FLOW.POLICY.SET response omitted %s retry %s %d", scope, field, expected)
	}
	return nil
}

// PolicyGet reads the policy of a type, or of one state of it, with the
// defaults filled in. An empty state means the whole type. A type without a
// policy has Generation 0.
//
//	policy, err := client.PolicyGet(ctx, "payment", "")
//	if err != nil {
//		return err
//	}
//	fmt.Println(policy.Generation, policy.Retry["max_retries"])
func (c *Client) PolicyGet(ctx context.Context, flowType, state string) (PolicySnapshot, error) {
	if err := validatePublicFlowType("flow type", flowType); err != nil {
		return PolicySnapshot{}, err
	}
	args := []any{"FLOW.POLICY.GET", flowType}
	appendOpt(&args, "STATE", state)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return PolicySnapshot{}, err
	}
	return decodePolicySnapshot(value, flowType, state)
}

// RetentionCleanup removes ended Flows whose retention is over, and ends Flows
// that are older than their MaxActiveMS. The server does both by itself: use
// this in tests, or to free space now. It returns counts under "flows",
// "history", "values" and "active_timeouts", and "more?" when there is more to
// do.
//
//	removed, err := client.RetentionCleanup(ctx, ferricstore.RetentionCleanupOptions{
//		Limit: ferricstore.Int(1_000),
//	})
//	if err != nil {
//		return err
//	}
//	fmt.Println(removed["flows"], "Flows removed")
func (c *Client) RetentionCleanup(ctx context.Context, opt RetentionCleanupOptions) (map[string]any, error) {
	if err := validateRetentionCleanup(opt); err != nil {
		return nil, err
	}
	args := []any{"FLOW.RETENTION_CLEANUP"}
	appendIntPtr(&args, "LIMIT", opt.Limit)
	appendInt64Ptr(&args, "NOW", opt.NowMS)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	return nativeMap(value)
}

func appendPolicyRetention(args *[]any, ttlMS, historyMaxEvents int64) {
	if ttlMS != 0 {
		appendOpt(args, "RETENTION_TTL_MS", ttlMS)
	}
	if historyMaxEvents != 0 {
		appendOpt(args, "HISTORY_MAX_EVENTS", historyMaxEvents)
	}
}

func appendRetryPolicy(args *[]any, policy RetryPolicy) {
	if policy.MaxRetries != 0 || policy.MaxRetriesSet {
		appendOpt(args, "MAX_RETRIES", policy.MaxRetries)
	}
	backoff := policy.Backoff
	if backoff != "" {
		backoff = strings.ToLower(strings.TrimSpace(backoff))
	}
	appendOpt(args, "BACKOFF", backoff)
	if policy.BaseMS != 0 || policy.BaseMSSet {
		appendOpt(args, "BASE_MS", policy.BaseMS)
	}
	if policy.MaxMS != 0 || policy.MaxMSSet {
		appendOpt(args, "MAX_MS", policy.MaxMS)
	}
	if policy.JitterPct != 0 || policy.JitterPctSet {
		appendOpt(args, "JITTER_PCT", policy.JitterPct)
	}
	appendOpt(args, "EXHAUSTED_TO", policy.ExhaustedTo)
}

func flowStateModeCommandToken(mode FlowStateMode) (string, error) {
	switch strings.ToUpper(string(mode)) {
	case string(FlowStateModeParallel):
		return string(FlowStateModeParallel), nil
	case string(FlowStateModeFIFO):
		return string(FlowStateModeFIFO), nil
	default:
		return "", errors.New("ERR flow state mode must be parallel or fifo")
	}
}
