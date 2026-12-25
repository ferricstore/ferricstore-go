package ferricstore

import (
	"context"
	"errors"
	"sync"
)

// AppliedOutcome tells the worker that the Flow was moved already, by
// [WorkflowContext.Advance] or [WorkflowContext.Step], so that it does not move
// it again. Return it from the handler as it is; an empty one is refused.
type AppliedOutcome struct {
	claim   ClaimedItem
	applied bool
}

func (AppliedOutcome) kind() string { return "applied" }

// Claim returns the new claim of the Flow after the move. Do not use it after
// the handler has returned: the worker gives the Flow free then.
func (o AppliedOutcome) Claim() ClaimedItem { return o.claim }

// WorkflowStepResult is what [WorkflowContext.Step] returns: the result of the
// step, and whether it ran now or was read from an earlier run.
type WorkflowStepResult struct {
	claim   ClaimedItem
	result  any
	outcome AppliedOutcome
	applied bool
}

// Claim returns the claim of the Flow after the step.
func (r WorkflowStepResult) Claim() ClaimedItem { return r.claim }

// Result returns what the step produced, now or in an earlier run, decoded by
// the client's [Codec].
func (r WorkflowStepResult) Result() any { return r.result }

// Applied is true when the step ran now, and false when its stored result was
// read.
func (r WorkflowStepResult) Applied() bool { return r.applied }

// AppliedOutcome returns the outcome to return from the handler when the step
// ran now. The second result is false when the stored result was read: then the
// handler goes on and decides what comes next. [WorkflowStepResult.OutcomeOr]
// does both in one line.
func (r WorkflowStepResult) AppliedOutcome() (AppliedOutcome, bool) {
	return r.outcome, r.applied
}

// OutcomeOr returns what the handler should return: the move that the step
// already made, or next when the step had run before.
//
//	charge := func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
//		step, err := w.Step(ctx, "charge:v1", func() (any, error) {
//			return chargeCard(ctx, w.ID()+":charge")
//		}, "charged")
//		if err != nil {
//			return nil, err
//		}
//		return step.OutcomeOr(ferricstore.TransitionTo("ship", step.Result())), nil
//	}
//	workflow.State("charge", charge).State("charged", charge)
func (r WorkflowStepResult) OutcomeOr(replayed Outcome) Outcome {
	if r.applied {
		return r.outcome
	}
	return replayed
}

// Advance moves the Flow to toState while the handler still holds it, so that a
// long handler can note how far it got. Return the result as the outcome, or go
// on and advance again.
//
//	workflow.State("import", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
//		// load the first half here
//		if _, err := w.Advance(ctx, "half_loaded"); err != nil {
//			return nil, err
//		}
//		// load the second half here
//		return w.Advance(ctx, "loaded")
//	})
//
// If the process dies, the next worker starts in the state that was reached, so
// that state needs a handler too. After each call the Flow is held for the
// LeaseMS of the worker, which goes on to extend it.
func (c *WorkflowContext) Advance(ctx context.Context, toState string) (AppliedOutcome, error) {
	if c == nil {
		return AppliedOutcome{}, errors.New("workflow context is required")
	}
	if c.Client == nil {
		return AppliedOutcome{}, errors.New("workflow context client is required")
	}
	claim := c.claim()
	refreshed, err := c.Client.advanceClaim(ctx, claim, toState, c.stepLeaseMS(), nil)
	if err != nil {
		c.markUncertain(err)
		return AppliedOutcome{}, err
	}
	c.adopt(refreshed)
	return newAppliedOutcome(refreshed), nil
}

// Step runs something once and keeps its result in the Flow, for work that must
// not be done again when a later part fails: charging a card, asking a language
// model. name is its stable name in the Flow: change it when run does something
// else. run does the work. The result and the move to toState are stored
// together.
//
// Register the same handler for both states. The first time, in "charge", it
// charges and moves the Flow to "charged". The next claim runs the handler
// again in "charged", where Step returns the stored receipt without charging:
//
//	charge := func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
//		step, err := w.Step(ctx, "charge:v1", func() (any, error) {
//			return chargeCard(ctx, w.ID()+":charge") // the provider's idempotency key
//		}, "charged")
//		if err != nil {
//			return nil, err
//		}
//		return step.OutcomeOr(ferricstore.TransitionTo("ship", step.Result())), nil
//	}
//	workflow.State("charge", charge).State("charged", charge)
//
// The worker holds the Flow while run works, however long that takes. A process
// that dies after run and before the result is stored runs it again, so other
// systems still need an idempotency key. An error of run is returned as it is.
// [ErrDurableMutationUncertain] means that nobody knows whether the result was
// stored: return it, and the worker leaves the Flow to a later claim.
func (c *WorkflowContext) Step(
	ctx context.Context,
	name string,
	run func() (any, error),
	toState string,
) (WorkflowStepResult, error) {
	if c == nil {
		return WorkflowStepResult{}, errors.New("workflow context is required")
	}
	if c.Client == nil {
		return WorkflowStepResult{}, errors.New("workflow context client is required")
	}
	claim := c.claim()
	refreshed, result, disposition, err := c.Client.stepWithDisposition(ctx, claim, name, run, toState, c.stepLeaseMS())
	if err != nil {
		c.markUncertain(err)
		return WorkflowStepResult{}, err
	}
	c.adopt(refreshed)
	step := WorkflowStepResult{claim: refreshed, result: result}
	if disposition == durableStepApplied {
		step.outcome = newAppliedOutcome(refreshed)
		step.applied = true
	}
	return step, nil
}

func newAppliedOutcome(claim ClaimedItem) AppliedOutcome {
	return AppliedOutcome{claim: claim, applied: true}
}

func (o AppliedOutcome) validate(job FlowRecord) error {
	if !o.applied {
		return errors.New("workflow handler returned an uninitialized applied outcome")
	}
	if o.claim.ID == "" || o.claim.LeaseToken == "" || o.claim.FencingToken <= 0 ||
		o.claim.State != "running" || o.claim.RunState == "" {
		return errors.New("workflow handler returned an invalid applied outcome")
	}
	if o.claim.ID != job.ID || o.claim.PartitionKey != job.PartitionKey ||
		o.claim.LeaseToken != job.LeaseToken || o.claim.FencingToken != job.FencingToken ||
		o.claim.State != job.State || o.claim.RunState != job.RunState {
		return errors.New("workflow handler returned a stale applied outcome")
	}
	return nil
}

type workflowContextState struct {
	// leaseMS is how long a step holds the Flow; 0 means 30,000.
	leaseMS   int64
	mu        sync.RWMutex
	job       FlowRecord
	uncertain error
}

func newWorkflowContextState(job FlowRecord) *workflowContextState {
	return &workflowContextState{job: job}
}

func (s *workflowContextState) snapshot() FlowRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.job
}

func (s *workflowContextState) store(job FlowRecord) {
	s.mu.Lock()
	s.job = job
	s.mu.Unlock()
}

func (s *workflowContextState) markUncertain(err error) {
	if !errors.Is(err, ErrDurableMutationUncertain) {
		return
	}
	s.mu.Lock()
	if s.uncertain == nil {
		s.uncertain = err
	}
	s.mu.Unlock()
}

func (s *workflowContextState) uncertainty() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.uncertain
}

func (s *workflowContextState) snapshotWithUncertainty() (FlowRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.job, s.uncertain
}

func (c WorkflowContext) currentJob() FlowRecord {
	if c.state != nil {
		return c.state.snapshot()
	}
	return c.Job
}

func (c WorkflowContext) claim() ClaimedItem {
	job := c.currentJob()
	runState := job.RunState
	if runState == "" {
		runState = c.StateName
	}
	if runState == "" && job.State != "running" {
		runState = job.State
	}
	return ClaimedItem{
		ID:           job.ID,
		LeaseToken:   job.LeaseToken,
		FencingToken: job.FencingToken,
		PartitionKey: job.PartitionKey,
		Type:         job.Type,
		State:        job.State,
		RunState:     runState,
		Payload:      job.Payload,
		Attributes:   job.Attributes,
	}
}

// stepLeaseMS is how long a step holds the Flow: as long as its worker does.
func (c WorkflowContext) stepLeaseMS() int64 {
	if c.state == nil || c.state.leaseMS == 0 {
		return defaultLeaseMS
	}
	return c.state.leaseMS
}

func (c *WorkflowContext) markUncertain(err error) {
	if c != nil && c.state != nil {
		c.state.markUncertain(err)
	}
}

func (c WorkflowContext) uncertainty() error {
	if c.state == nil {
		return nil
	}
	return c.state.uncertainty()
}

func (c *WorkflowContext) adopt(claim ClaimedItem) {
	job := c.currentJob()
	job.ID = claim.ID
	job.LeaseToken = claim.LeaseToken
	job.FencingToken = claim.FencingToken
	job.PartitionKey = claim.PartitionKey
	job.Type = claim.Type
	job.State = claim.State
	job.RunState = claim.RunState
	job.Payload = claim.Payload
	job.Attributes = claim.Attributes
	c.Job = job
	c.StateName = claim.RunState
	if c.state != nil {
		c.state.store(job)
	}
}
