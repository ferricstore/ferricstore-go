package ferricstore

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
)

const (
	maxClaimPreferStates = 16
	maxClaimPreferPairs  = 64
)

// ErrClaimPreferenceUnsupported is returned by [Client.OpenPushSubscription]
// when its claim prefers partitions and the server cannot (ferricstore2 0.2.12
// or newer can). Other claims go out and are refused by the server.
var ErrClaimPreferenceUnsupported = errors.New("ferricstore server does not support preferred partitions; it needs ferricstore2 0.2.12 or newer")

// ErrClaimStatePreferenceUnsupported is returned when a claim names
// PreferStates and the server does not advertise claim_state_preference
// (requires ferricstore2 0.2.18 or newer).
var ErrClaimStatePreferenceUnsupported = errors.New("ferricstore server does not support preferred states; requires ferricstore2 0.2.18 or newer")

func validateClaimPreference(partitions []string, windowMS int64) error {
	if windowMS < 0 {
		return errors.New("flow prefer window milliseconds must be positive")
	}
	if windowMS > maxBlockingTimeoutMS {
		return fmt.Errorf("flow prefer window milliseconds must be at most %d", maxBlockingTimeoutMS)
	}
	return validateClaimStrings("preferred partitions", partitions)
}

func validateClaimPreferenceWithStates(
	partitions []string,
	states []string,
	windowMS int64,
	filterState string,
	filterStates []string,
) error {
	if err := validateClaimPreference(partitions, windowMS); err != nil {
		return err
	}
	if len(states) == 0 {
		return nil
	}
	if len(states) > maxClaimPreferStates {
		return fmt.Errorf("flow prefer_states supports at most %d states", maxClaimPreferStates)
	}
	for _, state := range states {
		if state == "" {
			return errors.New("flow preferred states must be non-empty strings")
		}
		if state == "running" {
			return errors.New("flow prefer_states cannot include running")
		}
		if strings.EqualFold(state, "any") {
			return errors.New("flow prefer_states cannot include any")
		}
	}
	if dup, ok := firstDuplicateString(states); ok {
		return fmt.Errorf("flow prefer_states contains duplicate state %q", dup)
	}
	if max(1, len(partitions))*max(1, len(states)) > maxClaimPreferPairs {
		return fmt.Errorf("flow prefer_partitions and prefer_states product must be at most %d", maxClaimPreferPairs)
	}
	if filterState != "" && !strings.EqualFold(filterState, "ANY") {
		for _, state := range states {
			if state != filterState {
				return fmt.Errorf("flow prefer_states state %q is not in claimed states", state)
			}
		}
	} else if len(filterStates) > 0 && !(len(filterStates) == 1 && strings.EqualFold(filterStates[0], "ANY")) {
		for _, state := range states {
			if !slices.Contains(filterStates, state) {
				return fmt.Errorf("flow prefer_states state %q is not in claimed states", state)
			}
		}
	}
	return nil
}

func appendClaimPreference(args *[]any, partitions, states []string, windowMS int64) {
	if len(partitions) == 0 && len(states) == 0 {
		return
	}
	if len(partitions) > 0 {
		*args = append(*args, "PREFER_PARTITIONS", len(partitions))
		for _, partition := range partitions {
			*args = append(*args, partition)
		}
	}
	if len(states) > 0 {
		*args = append(*args, "PREFER_STATES", len(states))
		for _, state := range states {
			*args = append(*args, state)
		}
	}
	if windowMS > 0 {
		*args = append(*args, "PREFER_WINDOW_MS", windowMS)
	}
}

// claimPreference is what partitions a worker prefers in its next claim.
func (opts WorkerOptions) claimPreference() []string {
	if opts.PreferPartitionsFunc != nil {
		return opts.PreferPartitionsFunc()
	}
	return opts.PreferPartitions
}

// claimPreferStates is what states a worker prefers in its next claim.
func (opts WorkerOptions) claimPreferStates() []string {
	if opts.PreferStatesFunc != nil {
		return opts.PreferStatesFunc()
	}
	return opts.PreferStates
}

func validateWorkerPreference(opts WorkerOptions) error {
	if opts.PreferPartitions != nil && opts.PreferPartitionsFunc != nil {
		return errors.New("worker PreferPartitions and PreferPartitionsFunc are mutually exclusive")
	}
	if opts.PreferStates != nil && opts.PreferStatesFunc != nil {
		return errors.New("worker PreferStates and PreferStatesFunc are mutually exclusive")
	}
	if opts.WorkerPool != nil {
		if len(opts.PreferPartitions) > 0 || opts.PreferPartitionsFunc != nil {
			return errors.New("worker WorkerPool cannot be combined with PreferPartitions or PreferPartitionsFunc")
		}
		if err := validateWorkerPoolOptions(*opts.WorkerPool); err != nil {
			return err
		}
	}
	return validateClaimPreferenceWithStates(
		opts.PreferPartitions, opts.PreferStates, opts.PreferWindowMS, opts.State, opts.States,
	)
}

// readsCompactClaimLocked reports whether the connected server reads opt's
// compact form. One that cannot prefer partitions gets the map form, which it
// refuses by the option's name. Caller must hold e.mu.
func (e *NativeExecutor) readsCompactClaimLocked(opt ClaimDueOptions) bool {
	return (len(opt.PreferPartitions) == 0 || e.claimPreference) &&
		(len(opt.PreferStates) == 0 || e.claimStatePreference)
}

// writePreference ends a compact claim whose partition mode carries
// nativeCompactClaimPreference and/or nativeCompactClaimStatePreference.
func (p nativeFlowClaimDuePayload) writePreference(w *nativeCompactPayloadWriter) error {
	if len(p.preferPartitions) == 0 && len(p.preferStates) == 0 {
		return nil
	}
	windowMS := p.preferWindowMS
	if windowMS == 0 {
		windowMS = -1 // the server's default
	}
	if err := w.int64(windowMS); err != nil {
		return err
	}
	if err := writeCompactPreferenceNames(w, p.preferPartitions); err != nil {
		return err
	}
	return writeCompactPreferenceNames(w, p.preferStates)
}

func writeCompactPreferenceNames(w *nativeCompactPayloadWriter, names []string) error {
	if len(names) == 0 {
		return nil
	}
	if len(names) > math.MaxUint32 {
		return nativeEncodeLimitError{limit: w.buf.limit}
	}
	if err := w.uint32(uint32(len(names))); err != nil {
		return err
	}
	for _, name := range names {
		if err := w.binaryString(name); err != nil {
			return err
		}
	}
	return nil
}

func wrapClaimStatePreferenceError(err error) error {
	if err == nil || errors.Is(err, ErrClaimStatePreferenceUnsupported) {
		return err
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "unknown option") ||
		strings.Contains(lower, "unknown field") ||
		strings.Contains(lower, "has no option") ||
		strings.Contains(lower, "unsupported option") ||
		strings.Contains(lower, "syntax error") {
		return fmt.Errorf("%w: %w", ErrClaimStatePreferenceUnsupported, err)
	}
	return err
}
