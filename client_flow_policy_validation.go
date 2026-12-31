package ferricstore

import (
	"errors"
	"fmt"
	"strings"
)

const (
	maxFlowPolicyRetries    = 1_000
	maxFlowRetryDelayMS     = int64(2_592_000_000)
	maxFlowIndexedAttrs     = 3
	maxFlowPolicyGeneration = int64(9_007_199_254_740_991)
)

func validatePolicyOptions(flowType string, opt PolicyOptions) error {
	if err := validatePublicFlowType("flow type", flowType); err != nil {
		return err
	}
	if _, err := canonicalFlowMaxActiveMS(opt.MaxActiveMS); err != nil {
		return err
	}
	if err := validateMaxReleases(opt.MaxReleases); err != nil {
		return err
	}
	if err := validatePolicyRetention(opt.RetentionTTLMS, opt.HistoryMaxEvents); err != nil {
		return err
	}
	if err := validatePolicyArchive(opt.Archive, opt.ClearArchive); err != nil {
		return err
	}
	if opt.ExpectedGeneration != nil &&
		(*opt.ExpectedGeneration < 0 || *opt.ExpectedGeneration > maxFlowPolicyGeneration) {
		return fmt.Errorf(
			"flow policy expected_generation must be between 0 and %d",
			maxFlowPolicyGeneration,
		)
	}
	for _, name := range opt.IndexedAttributes {
		if _, err := validateFlowMetadataKey("attribute", name); err != nil {
			return err
		}
	}
	if len(opt.IndexedAttributes) > maxFlowIndexedAttrs {
		return fmt.Errorf("flow indexed attributes support at most %d keys", maxFlowIndexedAttrs)
	}
	if opt.IndexedStateMeta != "" {
		if _, err := validateFlowMetadataKey("state_meta", opt.IndexedStateMeta); err != nil {
			return err
		}
	}
	if opt.Retry != nil {
		if err := validateRetryPolicy(*opt.Retry); err != nil {
			return err
		}
	}
	for state, policy := range opt.States {
		if err := validateRequiredText("flow state", state); err != nil {
			return err
		}
		if state == "running" {
			return errors.New("flow policy state cannot be running")
		}
		if _, exists := opt.StatePolicies[state]; exists {
			return fmt.Errorf("flow state %q appears in both States and StatePolicies", state)
		}
		if err := validateRetryPolicy(policy); err != nil {
			return fmt.Errorf("flow state %q: %w", state, err)
		}
	}
	for state, policy := range opt.StatePolicies {
		if err := validateRequiredText("flow state", state); err != nil {
			return err
		}
		if state == "running" {
			return errors.New("flow policy state cannot be running")
		}
		if policy.Mode != "" {
			if _, err := flowStateModeCommandToken(policy.Mode); err != nil {
				return fmt.Errorf("flow state %q: %w", state, err)
			}
		}
		if policy.Retry != nil {
			if err := validateRetryPolicy(*policy.Retry); err != nil {
				return fmt.Errorf("flow state %q: %w", state, err)
			}
		}
		if err := validatePolicyRetention(policy.RetentionTTLMS, policy.HistoryMaxEvents); err != nil {
			return fmt.Errorf("flow state %q: %w", state, err)
		}
		if policy.MaxRunning < 0 {
			return fmt.Errorf("flow state %q: flow policy max running must be positive", state)
		}
	}
	return nil
}

func validatePolicyArchive(archive string, clearArchive bool) error {
	if archive != "" && clearArchive {
		return errors.New("flow policy Archive and ClearArchive are mutually exclusive")
	}
	if archive == "" {
		return nil
	}
	if len(archive) > maxFlowArchiveClassBytes {
		return fmt.Errorf("flow policy Archive must be between 1 and %d characters", maxFlowArchiveClassBytes)
	}
	if archive == "none" {
		return errors.New("flow policy Archive cannot be \"none\"; use ClearArchive to remove it")
	}
	for index := 0; index < len(archive); index++ {
		b := archive[index]
		if !((b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '-') {
			return fmt.Errorf("flow policy Archive %q may contain only lowercase ASCII letters, digits, and hyphens", archive)
		}
	}
	return nil
}

func validatePolicyRetention(ttlMS, historyMaxEvents int64) error {
	if ttlMS < 0 {
		return errors.New("flow policy retention milliseconds must be positive")
	}
	if historyMaxEvents < 0 {
		return errors.New("flow policy history max events must be positive")
	}
	return nil
}

func validateRetryPolicy(policy RetryPolicy) error {
	if policy.MaxRetries < 0 || policy.MaxRetries > maxFlowPolicyRetries {
		return fmt.Errorf("flow retry max_retries must be between 0 and %d", maxFlowPolicyRetries)
	}
	if policy.Backoff != "" {
		switch strings.ToLower(strings.TrimSpace(policy.Backoff)) {
		case "none", "fixed", "linear", "exponential":
		default:
			return errors.New("flow retry backoff must be none, fixed, linear, or exponential")
		}
	}
	if policy.BaseMS < 0 || policy.BaseMS > maxFlowRetryDelayMS {
		return fmt.Errorf("flow retry base_ms must be between 0 and %d", maxFlowRetryDelayMS)
	}
	if policy.MaxMS < 0 || policy.MaxMS > maxFlowRetryDelayMS {
		return fmt.Errorf("flow retry max_ms must be between 0 and %d", maxFlowRetryDelayMS)
	}
	if policy.JitterPct < 0 || policy.JitterPct > 100 {
		return errors.New("flow retry jitter_pct must be between 0 and 100")
	}
	if policy.ExhaustedTo == "running" {
		return errors.New("flow retry exhausted_to cannot be running")
	}
	return nil
}

func validateRetentionCleanup(opt RetentionCleanupOptions) error {
	if err := validateOptionalPositiveInt("limit", opt.Limit); err != nil {
		return err
	}
	return validateOptionalNonNegativeInt64("now_ms", opt.NowMS)
}
