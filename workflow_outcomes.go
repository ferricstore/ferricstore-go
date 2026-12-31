package ferricstore

import (
	"context"
	"errors"
	"slices"
)

// handledJob is what a workflow handler returned for one job.
type handledJob struct {
	context WorkflowContext
	outcome Outcome
	err     error
}

func (w *WorkflowWorker) invoke(ctx context.Context, job *heldJob, stateName string, handler WorkflowHandler) handledJob {
	handled := handledJob{context: WorkflowContext{
		Client:    w.workflow.client,
		Job:       job.record,
		StateName: stateName,
		state:     job.state,
	}}
	handled.outcome, handled.err = invokeWorkflowHandler(handler, ctx, handled.context)
	return handled
}

// handlerFor returns the state that job is in and the handler of that state. The
// handler is nil when the worker does not work on it. A claim for one state also
// brings Flows whose lease ran out in any other, so the state that was asked for
// does not say what to do.
func (w *WorkflowWorker) handlerFor(job FlowRecord, asked string, states []string) (string, WorkflowHandler) {
	state := job.RunState
	if state == "" {
		if asked == "" && len(states) == 1 {
			asked = states[0]
		}
		return asked, w.workflow.handlers[asked]
	}
	if state == asked || asked == "running" {
		return asked, w.workflow.handlers[asked]
	}
	if !slices.Contains(states, state) {
		return state, nil
	}
	return state, w.workflow.handlers[state]
}

// putBack lets a Flow wait in the state it is in, for a worker of that state. It
// is a transition, as servers before ferricstore2 0.2.11 cannot release.
func (w *WorkflowWorker) putBack(ctx context.Context, job FlowRecord, state string) (int, error) {
	_, err := w.workflow.client.Transition(ctx, TransitionOptions{
		ID:           job.ID,
		FromState:    job.State,
		ToState:      state,
		LeaseToken:   job.LeaseToken,
		FencingToken: job.FencingToken,
		PartitionKey: job.PartitionKey,
	})
	if err != nil && leaseGone(err.Error()) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return 1, nil
}

// release returns the handler's wish to hand the Flow back, if that was it.
func (h handledJob) release() (ReleaseResult, bool) {
	if h.context.uncertainty() != nil {
		return ReleaseResult{}, false
	}
	if h.err != nil {
		return releaseOutcome(h.err)
	}
	outcome, err := workflowOutcomeValue(h.outcome)
	if err != nil {
		return ReleaseResult{}, false
	}
	release, ok := outcome.(ReleaseResult)
	return release, ok
}

// settle stores what the handler decided and reports whether the server took it.
// Something that cannot be stored fails the Flow and says so there: the work is
// done, and doing it again would end the same way.
func (w *WorkflowWorker) settle(ctx context.Context, handled handledJob, errorPolicy ErrorPolicy, settled *settlement) bool {
	if handled.err != nil && errorPolicy == ErrorPolicyReturn && handled.context.uncertainty() == nil {
		settled.handlerFailed(handled.err)
		return false
	}
	err := w.applyHandled(ctx, handled, errorPolicy)
	if handled.err == nil && isUnstorableOutcomeFailure(err) && handled.context.uncertainty() == nil {
		if errorPolicy == ErrorPolicyReturn {
			settled.handlerFailed(err)
			return false
		}
		claim := claimedItem(handled.context.currentJob())
		err = w.workflow.client.failHeld(ctx, claim, &unstorableOutcomeError{cause: err})
	}
	settled.refused(err)
	return err == nil
}

// unstorableOutcomeError is what a Flow keeps when what its handler returned
// could not be sent.
type unstorableOutcomeError struct{ cause error }

func (e *unstorableOutcomeError) Error() string {
	return "what the handler returned cannot be stored: " + e.cause.Error()
}

func (e *unstorableOutcomeError) Unwrap() error { return e.cause }

func (w *WorkflowWorker) apply(
	ctx context.Context,
	job FlowRecord,
	stateName string,
	handler WorkflowHandler,
	errorPolicy ErrorPolicy,
) error {
	held := &heldJob{record: job, state: newWorkflowContextState(job)}
	return w.applyHandled(ctx, w.invoke(ctx, held, stateName, handler), errorPolicy)
}

func (w *WorkflowWorker) applyHandled(ctx context.Context, handled handledJob, errorPolicy ErrorPolicy) error {
	workflowCtx, outcome, err := handled.context, handled.outcome, handled.err
	// Context durable operations rotate the lease and fencing token. Always use
	// the most recent claim for error policy handling and outcome validation.
	job := workflowCtx.currentJob()
	if uncertain := workflowCtx.uncertainty(); uncertain != nil {
		// A successful commit may be hidden behind this transport/response
		// failure. Applying an error policy or handler outcome with the old claim
		// would be a second, stale mutation; recovery must inspect or reclaim.
		return uncertain
	}
	if err != nil {
		if errorPolicy == ErrorPolicyReturn {
			return err
		}
		if errorPolicy == ErrorPolicyFail {
			return w.workflow.client.failHeld(ctx, claimedItem(job), err)
		}
		return w.workflow.client.retryHeld(ctx, claimedItem(job), err)
	}
	outcome, err = workflowOutcomeValue(outcome)
	if err != nil {
		return markLocalOutcomeError(err)
	}
	switch value := outcome.(type) {
	case TransitionResult:
		if isFIFOStatePolicy(w.workflow.statePolicies[value.ToState]) {
			if job.PartitionKey == "" {
				return markLocalOutcomeError(errors.New("partition key is required for fifo state"))
			}
			if value.Priority != nil {
				return markLocalOutcomeError(errors.New("priority is not supported for fifo state"))
			}
		}
		_, err = w.workflow.client.Transition(ctx, TransitionOptions{
			ID:           job.ID,
			FromState:    job.State,
			ToState:      value.ToState,
			LeaseToken:   job.LeaseToken,
			FencingToken: job.FencingToken,
			PartitionKey: job.PartitionKey,
			Payload:      value.Payload,
			RunAtMS:      value.RunAtMS,
			Priority:     value.Priority,
			StateMeta:    value.StateMeta,
			NamedValues:  value.NamedValues,
		})
	case CompleteResult:
		_, err = w.workflow.client.Complete(ctx, CompleteOptions{
			ID:           job.ID,
			LeaseToken:   job.LeaseToken,
			FencingToken: job.FencingToken,
			PartitionKey: job.PartitionKey,
			Result:       value.Result,
			Payload:      value.Payload,
			TTLMS:        value.TTLMS,
			StateMeta:    value.StateMeta,
			NamedValues:  value.NamedValues,
		})
	case RetryResult:
		_, err = w.workflow.client.Retry(ctx, RetryOptions{
			ID:               job.ID,
			LeaseToken:       job.LeaseToken,
			FencingToken:     job.FencingToken,
			PartitionKey:     job.PartitionKey,
			Error:            value.Error,
			Payload:          value.Payload,
			RunAtMS:          value.RunAtMS,
			StateMeta:        value.StateMeta,
			AttributesMerge:  value.AttributesMerge,
			AttributesDelete: value.AttributesDelete,
		})
	case FailResult:
		_, err = w.workflow.client.Fail(ctx, FailOptions{
			ID:           job.ID,
			LeaseToken:   job.LeaseToken,
			FencingToken: job.FencingToken,
			PartitionKey: job.PartitionKey,
			Error:        value.Error,
			Payload:      value.Payload,
			TTLMS:        value.TTLMS,
			StateMeta:    value.StateMeta,
			NamedValues:  value.NamedValues,
		})
	case WaitForChildrenResult:
		err = w.applyWaitForChildren(ctx, job, value)
	case AppliedOutcome:
		if err = value.validate(job); err != nil {
			return markLocalOutcomeError(err)
		}
		// STEP_CONTINUE renews the claim so a handler can chain more durable
		// operations. Returning AppliedOutcome means the handler is finished;
		// release that refreshed claim into its logical run state so it does
		// not retain worker capacity until lease expiry.
		_, err = w.workflow.client.Transition(ctx, TransitionOptions{
			ID:           value.claim.ID,
			FromState:    value.claim.State,
			ToState:      value.claim.RunState,
			LeaseToken:   value.claim.LeaseToken,
			FencingToken: value.claim.FencingToken,
			PartitionKey: value.claim.PartitionKey,
		})
	default:
		err = markLocalOutcomeError(errors.New("workflow handler returned nil or unknown outcome"))
	}
	return err
}

func workflowOutcomeValue(outcome Outcome) (Outcome, error) {
	switch value := outcome.(type) {
	case *TransitionResult:
		if value != nil {
			return *value, nil
		}
	case *CompleteResult:
		if value != nil {
			return *value, nil
		}
	case *RetryResult:
		if value != nil {
			return *value, nil
		}
	case *FailResult:
		if value != nil {
			return *value, nil
		}
	case *ReleaseResult:
		if value != nil {
			return *value, nil
		}
	case *AppliedOutcome:
		if value != nil {
			return *value, nil
		}
	case *WaitForChildrenResult:
		if value != nil {
			return *value, nil
		}
	default:
		if outcome != nil {
			return outcome, nil
		}
	}
	return nil, errors.New("workflow handler returned nil or unknown outcome")
}
