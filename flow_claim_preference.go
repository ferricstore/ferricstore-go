package ferricstore

import (
	"errors"
	"fmt"
	"math"
)

// ErrClaimPreferenceUnsupported is returned by OpenPushSubscription when its
// claim prefers partitions and the server cannot (ferricstore2 0.2.12 or
// newer can). Other claims go out and are refused by the server.
var ErrClaimPreferenceUnsupported = errors.New("ferricstore server does not support preferred partitions; it needs ferricstore2 0.2.12 or newer")

func validateClaimPreference(partitions []string, windowMS int64) error {
	if windowMS < 0 {
		return errors.New("flow prefer window milliseconds must be positive")
	}
	if windowMS > maxBlockingTimeoutMS {
		return fmt.Errorf("flow prefer window milliseconds must be at most %d", maxBlockingTimeoutMS)
	}
	return validateClaimStrings("preferred partitions", partitions)
}

func appendClaimPreference(args *[]any, partitions []string, windowMS int64) {
	if len(partitions) == 0 {
		return
	}
	*args = append(*args, "PREFER_PARTITIONS", len(partitions))
	for _, partition := range partitions {
		*args = append(*args, partition)
	}
	if windowMS > 0 {
		*args = append(*args, "PREFER_WINDOW_MS", windowMS)
	}
}

// claimPreference is what a worker prefers in its next claim.
func (opts WorkerOptions) claimPreference() []string {
	if opts.PreferPartitionsFunc != nil {
		return opts.PreferPartitionsFunc()
	}
	return opts.PreferPartitions
}

func validateWorkerPreference(opts WorkerOptions) error {
	if opts.PreferPartitions != nil && opts.PreferPartitionsFunc != nil {
		return errors.New("worker PreferPartitions and PreferPartitionsFunc are mutually exclusive")
	}
	return validateClaimPreference(opts.PreferPartitions, opts.PreferWindowMS)
}

// readsCompactClaimLocked reports whether the connected server reads opt's
// compact form. One that cannot prefer partitions gets the map form, which it
// refuses by the option's name. Caller must hold e.mu.
func (e *NativeExecutor) readsCompactClaimLocked(opt ClaimDueOptions) bool {
	return len(opt.PreferPartitions) == 0 || e.claimPreference
}

// writePreference ends a compact claim whose partition mode carries
// nativeCompactClaimPreference.
func (p nativeFlowClaimDuePayload) writePreference(w *nativeCompactPayloadWriter) error {
	if len(p.preferPartitions) == 0 {
		return nil
	}
	windowMS := p.preferWindowMS
	if windowMS == 0 {
		windowMS = -1 // the server's default
	}
	if err := w.int64(windowMS); err != nil {
		return err
	}
	if len(p.preferPartitions) > math.MaxUint32 {
		return nativeEncodeLimitError{limit: w.buf.limit}
	}
	if err := w.uint32(uint32(len(p.preferPartitions))); err != nil {
		return err
	}
	for _, partition := range p.preferPartitions {
		if err := w.binaryString(partition); err != nil {
			return err
		}
	}
	return nil
}
