package ferricstore

import (
	"errors"
	"fmt"
	"strings"
)

// ErrStalePolicyGeneration says that the policy changed since you read it, so
// [Client.SetPolicy] with an ExpectedGeneration changed nothing. Read it again
// and decide.
var ErrStalePolicyGeneration = errors.New("ferricstore: stale flow policy generation")

// StalePolicyGenerationError is the error behind [ErrStalePolicyGeneration],
// with the type and the generation that was expected.
type StalePolicyGenerationError struct {
	// FlowType is the type whose policy was not changed.
	FlowType string
	// ExpectedGeneration is the generation the caller had read.
	ExpectedGeneration int64
	// Err is the answer of the server.
	Err error
}

// Error names the type and the generation that was expected.
func (e *StalePolicyGenerationError) Error() string {
	if e == nil {
		return ErrStalePolicyGeneration.Error()
	}
	return fmt.Sprintf(
		"%s for flow type %q at expected generation %d",
		ErrStalePolicyGeneration, e.FlowType, e.ExpectedGeneration,
	)
}

// Unwrap returns the answer of the server, for [errors.As] with a [NativeError].
func (e *StalePolicyGenerationError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is makes errors.Is find [ErrStalePolicyGeneration] in this error.
//
//	_, err := client.SetPolicy(ctx, "order", ferricstore.PolicyOptions{
//		ExpectedGeneration: ferricstore.Int64(3),
//		Retry:              &ferricstore.RetryPolicy{MaxRetries: 5},
//	})
//	if errors.Is(err, ferricstore.ErrStalePolicyGeneration) {
//		slog.Warn("somebody else deployed a newer policy")
//	}
func (e *StalePolicyGenerationError) Is(target error) bool {
	return e != nil && target == ErrStalePolicyGeneration
}

func policySetError(flowType string, expectedGeneration *int64, err error) error {
	if err == nil || expectedGeneration == nil || !isStalePolicyGenerationError(err) {
		return err
	}
	return &StalePolicyGenerationError{
		FlowType:           flowType,
		ExpectedGeneration: *expectedGeneration,
		Err:                err,
	}
}

func isStalePolicyGenerationError(err error) bool {
	const staleMessage = "ERR stale flow policy generation"
	if nativeErr, ok := nativeErrorValue(err); ok {
		return strings.EqualFold(strings.TrimSpace(nativeErrorMessage(nativeErr.Value)), staleMessage)
	}
	message := strings.TrimSpace(err.Error())
	return strings.EqualFold(message, staleMessage) ||
		strings.HasSuffix(strings.ToLower(message), strings.ToLower(": "+staleMessage))
}
