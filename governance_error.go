package ferricstore

import (
	"fmt"
	"strings"
	"time"
)

// GovernanceReason says which rule refused a call. In [GovernanceError].
type GovernanceReason string

// The rules that can refuse a call.
const (
	// GovernanceBudgetExhausted means that a budget has not that much left in
	// this window. See [Client.BudgetReserve].
	GovernanceBudgetExhausted GovernanceReason = "budget_exhausted"
	// GovernanceLimitExhausted means that as many things run as may. See
	// [Client.LimitSpend], and MaxRunning in [FlowStatePolicy].
	GovernanceLimitExhausted GovernanceReason = "limit_exhausted"
	// GovernanceCircuitOpen means that a service failed too often and is left
	// alone for a while. See [Client.CircuitOpen].
	GovernanceCircuitOpen GovernanceReason = "circuit_open"
	// GovernanceApprovalRequired means that a person must agree first. See
	// [Client.ApprovalRequest].
	GovernanceApprovalRequired GovernanceReason = "approval_required"
	// GovernanceEffectDenied means that a rule does not allow this effect. See
	// [Client.EffectReserve].
	GovernanceEffectDenied GovernanceReason = "effect_denied"
	// GovernanceUnavailable means that the server could not look at the rules
	// now.
	GovernanceUnavailable GovernanceReason = "governance_unavailable"
	// GovernanceConflict means a governance record already moved to a
	// conflicting state, such as an approval decided earlier.
	GovernanceConflict GovernanceReason = "governance_conflict"
)

var governanceReasons = map[string]GovernanceReason{
	"GOVERNANCE_APPROVAL_REQUIRED": GovernanceApprovalRequired,
	"GOVERNANCE_BUDGET_EXHAUSTED":  GovernanceBudgetExhausted,
	"GOVERNANCE_CIRCUIT_OPEN":      GovernanceCircuitOpen,
	"GOVERNANCE_CONFLICT":          GovernanceConflict,
	"GOVERNANCE_EFFECT_DENIED":     GovernanceEffectDenied,
	"GOVERNANCE_LIMIT_EXCEEDED":    GovernanceLimitExhausted,
	"GOVERNANCE_UNAVAILABLE":       GovernanceUnavailable,
}

// GovernanceError is a refusal by a rule of yours: a budget is used up, a limit
// is full, an effect is not allowed. Nothing was done. Find it with [errors.As]
// in the error of any call, over the native protocol and over HTTP:
//
//	limit, minute := int64(100), int64(time.Minute/time.Millisecond)
//	_, err := client.BudgetReserve(ctx, "sms:acme", 60, &limit, &minute, "", nil)
//	var refused *ferricstore.GovernanceError
//	if errors.As(err, &refused) && refused.Reason == ferricstore.GovernanceBudgetExhausted {
//		slog.Info("no budget left", "again in", refused.RetryAfter)
//		return nil
//	}
//	return err
//
// The error of the call itself stays a [NativeError] or an [HTTPError].
type GovernanceError struct {
	// Reason is the rule that refused.
	Reason GovernanceReason
	// Message explains the refusal for a person.
	Message string
	// RetryAfter is when it is worth to ask again, or 0 when the server did not
	// say.
	RetryAfter time.Duration
	// Details are all fields the server sent, such as "limit" and "scope".
	Details map[string]any
}

// limitExhaustedMessage is how a refused claim begins where the server has no
// room for the code, as in the answer to a completion and a claim in one
// request.
const limitExhaustedMessage = "Governance credits exhausted for "

// Error returns the message of the server, or the reason when there is none.
func (e *GovernanceError) Error() string {
	if e == nil {
		return "ferricstore refused by a governance rule"
	}
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("ferricstore refused: %s", strings.ReplaceAll(string(e.Reason), "_", " "))
}

// As lets [errors.As] find a [GovernanceError] in this error, when a budget, a
// limit or another rule refused the command.
//
//	_, err := client.ClaimDue(ctx, ferricstore.ClaimDueOptions{Type: "email", Worker: "mailer-1"})
//	var refused *ferricstore.GovernanceError
//	if errors.As(err, &refused) {
//		slog.Info("not now", "reason", refused.Reason)
//	}
func (e NativeError) As(target any) bool {
	return governanceErrorAs(target, e.Value, e.Kind, nativeErrorMessage(e.Value))
}

// As lets [errors.As] find a [GovernanceError] in this error, when a budget, a
// limit or another rule refused the command.
//
//	_, err := client.ClaimDue(ctx, ferricstore.ClaimDueOptions{Type: "email", Worker: "mailer-1"})
//	var refused *ferricstore.GovernanceError
//	if errors.As(err, &refused) {
//		time.Sleep(refused.RetryAfter)
//	}
func (e *HTTPError) As(target any) bool {
	if e == nil || !governanceErrorAs(target, e.Details, e.Code, e.Message) {
		return false
	}
	if refused := target.(**GovernanceError); (*refused).RetryAfter == 0 {
		(*refused).RetryAfter = nativeRetryAfter(e.RetryAfterMS)
	}
	return true
}

func governanceErrorAs(target, details any, fallbackCode, message string) bool {
	refused, ok := target.(**GovernanceError)
	if !ok {
		return false
	}
	code := asString(nativeErrorField(details, "code"))
	if code == "" {
		code = fallbackCode
	}
	reason, known := governanceReasons[strings.ToUpper(code)]
	if !known && isLimitExhaustedMessage(message) {
		reason, known = GovernanceLimitExhausted, true
	}
	if !known {
		return false
	}
	fields, _ := nativeMap(details)
	*refused = &GovernanceError{
		Reason: reason, Message: message, Details: fields,
		RetryAfter: governanceRetryAfter(nativeErrorField(details, "retry_after_ms")),
	}
	return true
}

func isLimitExhaustedMessage(message string) bool {
	trimmed := strings.TrimPrefix(strings.TrimSpace(message), "ERR ")
	return strings.HasPrefix(trimmed, limitExhaustedMessage) ||
		strings.HasPrefix(trimmed, "Governance limit exceeded")
}

func governanceRetryAfter(value any) time.Duration {
	return nativeRetryAfter(asInt64(value))
}
