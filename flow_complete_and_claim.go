package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ErrFlowCompleteAndClaimUnsupported is returned by [Client.CompleteAndClaim]
// with NoFallback when both parts cannot go in one request: the server is not
// ferricstore2 0.2.2 or newer, the client is not a single-node native client
// ([NewClient] or a ferric:// URL), or the options need more than the compact
// form carries.
var ErrFlowCompleteAndClaimUnsupported = errors.New("ferricstore FLOW.COMPLETE_AND_CLAIM is unavailable")

// CompleteAndClaimOptions finishes claimed jobs and claims the next ones.
//
//	next := ferricstore.ClaimDueOptions{Type: "email", Worker: "mailer-1", Limit: 50}
//	result, err := client.CompleteAndClaim(ctx, ferricstore.CompleteAndClaimOptions{
//		Complete: ferricstore.CompleteManyOptions{Items: jobs},
//		Claim:    next,
//	})
type CompleteAndClaimOptions struct {
	// Complete lists the jobs to complete. With no items the call only claims.
	Complete CompleteManyOptions
	// Claim describes the next claim. Jobs come back as with ClaimJobs.
	Claim ClaimDueOptions
	// NoFallback returns ErrFlowCompleteAndClaimUnsupported instead of
	// running CompleteMany, then ClaimJobs, when one request is not possible.
	NoFallback bool
}

// CompleteAndClaimResult reports each side on its own: a failed completion
// does not discard the jobs the claim leased, nor the reverse.
type CompleteAndClaimResult struct {
	// Completed counts the jobs the server completed.
	Completed int
	// Claimed holds the newly leased jobs, also when CompleteErr is set.
	Claimed []ClaimedItem
	// CompleteErr is the completion side's error; a *CompleteItemsError names
	// the items the server rejected while it completed the others.
	CompleteErr error
	// ClaimErr is the error of the claim, or nil. The completions may have
	// worked all the same.
	ClaimErr error
}

// CompleteItemsError names the jobs that the server refused to complete, while
// it completed the others.
type CompleteItemsError struct {
	// Failures are the refused jobs, in the order they were sent.
	Failures []CompleteItemFailure
}

// CompleteItemFailure is one job that the server refused to complete.
type CompleteItemFailure struct {
	// Item is the job as it was sent.
	Item ClaimedItem
	// Message is the answer of the server, such as "ERR stale flow lease".
	Message string
}

// Error lists the refused jobs with the reason of each.
func (e *CompleteItemsError) Error() string {
	if e == nil || len(e.Failures) == 0 {
		return "ferricstore completions were rejected"
	}
	messages := make([]string, 0, len(e.Failures))
	for _, failure := range e.Failures {
		messages = append(messages, fmt.Sprintf("%s: %s", failure.Item.ID, failure.Message))
	}
	return fmt.Sprintf("ferricstore rejected %d completions (%s)", len(e.Failures), strings.Join(messages, "; "))
}

// CompleteAndClaim completes the jobs of the last claim and claims the next
// batch in one round trip. Use it in a loop of your own that goes through many
// short jobs.
//
//	next := ferricstore.ClaimDueOptions{Type: "email", Worker: "mailer-1", Limit: 50}
//	jobs, err := client.ClaimJobs(ctx, next)
//	for err == nil && len(jobs) > 0 {
//		// Do the jobs here, then finish them and get the next ones.
//		var result ferricstore.CompleteAndClaimResult
//		result, err = client.CompleteAndClaim(ctx, ferricstore.CompleteAndClaimOptions{
//			Complete: ferricstore.CompleteManyOptions{Items: jobs},
//			Claim:    next,
//		})
//		jobs = result.Claimed
//		var refused *ferricstore.CompleteItemsError
//		if errors.As(err, &refused) {
//			err = nil // those leases ran out; other workers have the jobs
//		}
//	}
//	return err
//
// The error joins CompleteErr and ClaimErr. Use Claimed even when the error is
// not nil: those jobs are held by this worker.
//
// One request needs ferricstore2 0.2.2 or newer, and options that fit the
// compact form: no result, payload or values on the completion, and no payloads
// or several states on the claim. Otherwise the call runs [Client.CompleteMany]
// and then [Client.ClaimJobs]. That choice is made before anything is sent, so
// a request that the server may have run is never sent again.
func (c *Client) CompleteAndClaim(ctx context.Context, opt CompleteAndClaimOptions) (CompleteAndClaimResult, error) {
	opt.Claim.JobOnly = true
	if len(opt.Complete.Items) > 0 {
		if err := validateCompleteManyOptions(opt.Complete); err != nil {
			return CompleteAndClaimResult{}, err
		}
		if err := validateClaimedItemPartitions(opt.Complete.PartitionKey, opt.Complete.Items, "FLOW.COMPLETE_MANY"); err != nil {
			return CompleteAndClaimResult{}, err
		}
	}
	if err := validateClaimDueOptions(opt.Claim); err != nil {
		return CompleteAndClaimResult{}, err
	}
	if len(opt.Claim.PreferStates) > 0 {
		if err := c.checkServerCapability(ctx, nativeCapClaimStatePreference); err != nil {
			return CompleteAndClaimResult{}, err
		}
	}
	result, fused, err := c.tryCompleteAndClaimFused(ctx, opt)
	if fused || err != nil {
		return result, err
	}
	if opt.NoFallback {
		return CompleteAndClaimResult{}, ErrFlowCompleteAndClaimUnsupported
	}
	return c.completeThenClaim(ctx, opt)
}

func (c *Client) completeThenClaim(ctx context.Context, opt CompleteAndClaimOptions) (CompleteAndClaimResult, error) {
	var result CompleteAndClaimResult
	if len(opt.Complete.Items) > 0 {
		_, result.CompleteErr = c.CompleteMany(ctx, opt.Complete)
		var refused *CompleteItemsError
		if errors.As(result.CompleteErr, &refused) {
			result.Completed = len(opt.Complete.Items) - len(refused.Failures)
		} else if result.CompleteErr == nil {
			result.Completed = len(opt.Complete.Items)
		}
	}
	result.Claimed, result.ClaimErr = c.ClaimJobs(ctx, opt.Claim)
	return result, errors.Join(result.CompleteErr, result.ClaimErr)
}

// tryCompleteAndClaimFused reports fused=false, with no error, when the
// request must take the two-call path.
func (c *Client) tryCompleteAndClaimFused(ctx context.Context, opt CompleteAndClaimOptions) (CompleteAndClaimResult, bool, error) {
	native, ok := c.exec.(*NativeExecutor)
	if !ok || !completeManyCompactEligible(opt.Complete) || !claimDueCompactEligible(opt.Claim) {
		return CompleteAndClaimResult{}, false, nil
	}
	if err := c.legacyGate.readLock(ctx); err != nil {
		return CompleteAndClaimResult{}, false, err
	}
	defer c.legacyGate.readUnlock()
	if c.currentLegacySession() != nil {
		return CompleteAndClaimResult{}, false, nil
	}
	complete, err := compactCompleteManyPayload(opt.Complete, valueOrNow(opt.Complete.NowMS))
	if err != nil {
		return CompleteAndClaimResult{}, false, err
	}
	leaseMS, limit := claimLeaseAndLimit(opt.Claim)
	claim := compactClaimDuePayload(opt.Claim, leaseMS, limit)
	payload := nativeFlowCompleteAndClaimPayload{complete: complete, claim: claim}
	budget := nativeBlockingMillisecondsBudget(claim.blockMS)
	var requiredCap nativeServerCapability
	if len(opt.Claim.PreferStates) > 0 {
		requiredCap = nativeCapClaimStatePreference
	}
	value, err := native.requestWithBudgetAndCapability(
		ctx, nativeOpFlowCompleteAndClaim, nativeAutoLaneID, payload, nativeFlagCustomPayload, budget,
		func(e *NativeExecutor) bool {
			return e.advertisesCompactCodecLocked(nativeOpFlowCompleteAndClaim, nativeCodecFlowCompleteAndClaim) &&
				e.readsCompactClaimLocked(opt.Claim)
		},
		requiredCap,
	)
	if errors.Is(err, errNativeCompactUnsupported) {
		return CompleteAndClaimResult{}, false, nil
	}
	if err != nil {
		return CompleteAndClaimResult{}, true, err
	}
	raw, ok := value.(nativeCompactRawReply)
	if !ok {
		return CompleteAndClaimResult{}, true, fmt.Errorf("FLOW.COMPLETE_AND_CLAIM returned %T, want its compact reply", value)
	}
	reply, err := decodeNativeCompleteAndClaimReply(raw, compactClaimLayout(claim.returnMode))
	if err != nil {
		return CompleteAndClaimResult{}, true, err
	}
	result, err := completeAndClaimResult(reply, opt.Complete.Items, limit)
	return result, true, err
}

func completeAndClaimResult(reply nativeCompleteAndClaimReply, items []ClaimedItem, limit int) (CompleteAndClaimResult, error) {
	result := CompleteAndClaimResult{CompleteErr: reply.completeErr, ClaimErr: reply.claimErr}
	switch {
	case reply.completeErr != nil:
	case reply.completeCount != len(items):
		result.CompleteErr = fmt.Errorf(
			"FLOW.COMPLETE_AND_CLAIM acknowledged %d completions, sent %d", reply.completeCount, len(items),
		)
	case len(reply.itemErrors) > 0:
		refused := completeItemsError(reply.itemErrors, items)
		result.Completed = len(items) - len(refused.Failures)
		result.CompleteErr = refused
	default:
		result.Completed = len(items)
	}
	if reply.claimErr == nil {
		if err := validateFlowResponseLimit("FLOW.COMPLETE_AND_CLAIM", reply.claimed, limit); err != nil {
			result.ClaimErr = err
		} else if result.Claimed, err = claimedItemsFromNative(reply.claimed, nil); err != nil {
			result.Claimed, result.ClaimErr = nil, err
		}
	}
	return result, errors.Join(result.CompleteErr, result.ClaimErr)
}

// claimLeaseAndLimit applies ClaimDue's defaults.
func claimLeaseAndLimit(opt ClaimDueOptions) (int64, int) {
	leaseMS := opt.LeaseMS
	if leaseMS == 0 {
		leaseMS = 30000
	}
	limit := opt.Limit
	if limit == 0 {
		limit = 1
	}
	return leaseMS, limit
}
