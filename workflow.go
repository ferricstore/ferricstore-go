package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
)

type Outcome interface {
	kind() string
}

type TransitionResult struct {
	ToState   string
	Payload   any
	RunAtMS   int64
	Priority  *int64
	StateMeta map[string]any
	NamedValues
}

func (TransitionResult) kind() string { return "transition" }

type CompleteResult struct {
	Result    any
	Payload   any
	TTLMS     *int64
	StateMeta map[string]any
	NamedValues
}

func (CompleteResult) kind() string { return "complete" }

type RetryResult struct {
	Error            any
	Payload          any
	RunAtMS          int64
	StateMeta        map[string]any
	AttributesMerge  map[string]any
	AttributesDelete []string
}

func (RetryResult) kind() string { return "retry" }

type FailResult struct {
	Error     any
	Payload   any
	TTLMS     *int64
	StateMeta map[string]any
	NamedValues
}

func (FailResult) kind() string { return "fail" }

func TransitionTo(state string, payload any) TransitionResult {
	return TransitionResult{ToState: state, Payload: payload}
}

func CompleteWith(result any) CompleteResult {
	return CompleteResult{Result: result}
}

func RetryWith(err any) RetryResult {
	return RetryResult{Error: err}
}

func FailWith(err any) FailResult {
	return FailResult{Error: err}
}

type WorkflowHandler func(context.Context, WorkflowContext) (Outcome, error)

type WorkflowContext struct {
	Client    *Client
	Job       FlowRecord
	StateName string
	state     *workflowContextState
}

func (c WorkflowContext) ID() string   { return c.currentJob().ID }
func (c WorkflowContext) Type() string { return c.currentJob().Type }
func (c WorkflowContext) State() string {
	if runState := c.currentJob().RunState; runState != "" {
		return runState
	}
	if c.StateName != "" {
		return c.StateName
	}
	return c.currentJob().State
}
func (c WorkflowContext) PartitionKey() string { return c.currentJob().PartitionKey }
func (c WorkflowContext) Payload() any         { return c.currentJob().Payload }
func (c WorkflowContext) Value(name string) any {
	return c.currentJob().Values[name]
}

type WorkflowClient struct {
	client *Client
}

func NewWorkflowClient(client *Client) *WorkflowClient {
	return &WorkflowClient{client: client}
}

func (c *WorkflowClient) Workflow(flowType, initialState string) *Workflow {
	return &Workflow{
		client:        c.client,
		Type:          flowType,
		InitialState:  initialState,
		handlers:      map[string]WorkflowHandler{},
		statePolicies: map[string]FlowStatePolicy{},
	}
}

type Workflow struct {
	client           *Client
	Type             string
	InitialState     string
	handlers         map[string]WorkflowHandler
	statePolicies    map[string]FlowStatePolicy
	configurationErr error
}

func (w *Workflow) State(name string, handler WorkflowHandler, policy ...FlowStatePolicy) *Workflow {
	if strings.TrimSpace(name) == "" {
		w.recordConfigurationError(errors.New("workflow state name must be a non-empty string"))
		return w
	}
	if handler == nil {
		w.recordConfigurationError(fmt.Errorf("workflow state %q requires a handler", name))
		return w
	}
	if len(policy) > 1 {
		w.recordConfigurationError(fmt.Errorf("workflow state %q accepts at most one state policy", name))
		return w
	}
	if _, exists := w.handlers[name]; exists {
		w.recordConfigurationError(fmt.Errorf("duplicate workflow state %q", name))
		return w
	}
	w.handlers[name] = handler
	if len(policy) > 0 {
		w.statePolicies[name] = snapshotFlowStatePolicy(policy[0])
	}
	return w
}

func (w *Workflow) recordConfigurationError(err error) {
	if w.configurationErr == nil {
		w.configurationErr = err
	}
}

func (w *Workflow) InstallPolicy(ctx context.Context, opt PolicyOptions) (PolicySnapshot, error) {
	if w.configurationErr != nil {
		return PolicySnapshot{}, w.configurationErr
	}
	statePolicies := make(map[string]FlowStatePolicy, len(opt.StatePolicies)+len(w.statePolicies))
	for state, policy := range opt.StatePolicies {
		statePolicies[state] = snapshotFlowStatePolicy(policy)
	}
	for state, policy := range w.statePolicies {
		if _, exists := opt.States[state]; exists {
			return PolicySnapshot{}, fmt.Errorf("flow state %q appears in both States and workflow state policies", state)
		}
		if existing, exists := statePolicies[state]; exists && !equivalentFlowStatePolicy(existing, policy) {
			return PolicySnapshot{}, fmt.Errorf("flow state %q has conflicting PolicyOptions and workflow state policies", state)
		}
		statePolicies[state] = policy
	}
	opt.StatePolicies = statePolicies
	if opt.Replace == nil {
		opt.Replace = Bool(true)
	}
	value, err := w.client.SetPolicy(ctx, w.Type, opt)
	if err != nil {
		return PolicySnapshot{}, err
	}
	// Keep the successfully installed snapshot so worker-side checks use the
	// same FIFO/PARALLEL policy that was sent to the server.
	w.statePolicies = statePolicies
	return value, nil
}

func snapshotFlowStatePolicy(policy FlowStatePolicy) FlowStatePolicy {
	if policy.Retry != nil {
		retry := *policy.Retry
		policy.Retry = &retry
	}
	return policy
}

func equivalentFlowStatePolicy(left, right FlowStatePolicy) bool {
	leftMode, leftErr := flowStateModeCommandToken(left.Mode)
	rightMode, rightErr := flowStateModeCommandToken(right.Mode)
	if leftErr != nil || rightErr != nil {
		if left.Mode != right.Mode {
			return false
		}
	} else if leftMode != rightMode {
		return false
	}
	if left.Retry == nil || right.Retry == nil {
		return left.Retry == nil && right.Retry == nil
	}
	return *left.Retry == *right.Retry
}

func (w *Workflow) Start(ctx context.Context, id string, payload any, opt CreateOptions) (*FlowRecord, error) {
	if w.configurationErr != nil {
		return nil, w.configurationErr
	}
	if isFIFOStatePolicy(w.statePolicies[w.InitialState]) {
		if opt.PartitionKey == "" {
			return nil, errors.New("partition key is required for fifo state")
		}
		if opt.Priority != nil {
			return nil, errors.New("priority is not supported for fifo state")
		}
	}
	opt.ID = id
	opt.Type = w.Type
	opt.State = w.InitialState
	opt.Payload = payload
	return w.client.Create(ctx, opt)
}

func (w *Workflow) Worker(worker string, states []string, opts WorkerOptions) *WorkflowWorker {
	if len(states) == 0 {
		for state := range w.handlers {
			states = append(states, state)
		}
		slices.Sort(states)
	}
	opts.States = states
	opts = snapshotWorkerOptions(opts)
	return &WorkflowWorker{workflow: w, Worker: worker, Options: opts}
}

type WorkflowWorkerResult struct {
	Claimed    int
	Applied    int
	ClaimCalls int
	// Released counts the Flows handed back with no attempt spent.
	Released int
}

type WorkflowWorker struct {
	workflow *Workflow
	Worker   string
	Options  WorkerOptions
}

// RunOnce claims one batch of each state, runs its handlers and applies their outcomes.
func (w *WorkflowWorker) RunOnce(ctx context.Context) (WorkflowWorkerResult, error) {
	return w.runOnce(ctx, nil)
}

func (w *WorkflowWorker) runOnce(ctx context.Context, drain *workerDrain) (WorkflowWorkerResult, error) {
	if w.workflow.configurationErr != nil {
		return WorkflowWorkerResult{}, w.workflow.configurationErr
	}
	opts := w.Options
	if len(opts.States) == 0 {
		return WorkflowWorkerResult{}, errors.New("workflow worker requires at least one state")
	}
	if err := validateWorkerOptions(opts); err != nil {
		return WorkflowWorkerResult{}, err
	}
	if opts.BatchSize == 0 {
		opts.BatchSize = 10
	}
	if opts.Concurrency == 0 {
		opts.Concurrency = 1
	}
	for _, stateName := range opts.States {
		if w.workflow.handlers[stateName] == nil {
			return WorkflowWorkerResult{}, errors.New("no workflow handler for state " + stateName)
		}
	}
	var payload *bool
	if opts.ClaimPayload {
		payload = Bool(true)
	}
	result := WorkflowWorkerResult{}
	for _, stateName := range opts.States {
		if drain.draining() {
			break
		}
		handler := w.workflow.handlers[stateName]

		jobs, err := w.workflow.client.ClaimDue(ctx, ClaimDueOptions{
			Type:             w.workflow.Type,
			State:            stateName,
			Worker:           w.Worker,
			PartitionKey:     opts.PartitionKey,
			PartitionKeys:    opts.PartitionKeys,
			LeaseMS:          opts.LeaseMS,
			Limit:            opts.BatchSize,
			NowMS:            opts.NowMS,
			ReclaimExpired:   opts.ReclaimExpired,
			ReclaimRatio:     opts.ReclaimRatio,
			Payload:          payload,
			PreferPartitions: opts.claimPreference(),
			PreferWindowMS:   opts.PreferWindowMS,
		})
		result.ClaimCalls++
		if err != nil {
			return result, err
		}
		result.Claimed += len(jobs)
		if len(jobs) == 0 {
			continue
		}

		var mu sync.Mutex
		var firstErr error
		count := func(counter *int, by int, err error) {
			mu.Lock()
			defer mu.Unlock()
			*counter += by
			if err != nil && (firstErr == nil || (isOnlyContextError(firstErr) && !isOnlyContextError(err))) {
				firstErr = err
			}
		}
		batch := &heldBatch{
			drain:    drain,
			workflow: true,
			handle: func(handlerCtx context.Context, job *heldJob) func() {
				handled := w.invoke(handlerCtx, job, stateName, handler)
				return func() {
					if outcome, ok := handled.release(); ok {
						released, err := releaseClaims(ctx, w.workflow.client, []ClaimedItem{job.claim()}, outcome)
						count(&result.Released, released, err)
					} else if err := w.applyHandled(ctx, handled, opts.ErrorPolicy); err != nil {
						count(&result.Applied, 0, err)
					} else {
						count(&result.Applied, 1, nil)
					}
				}
			},
			release: func(claims []ClaimedItem, outcome ReleaseResult) {
				released, err := releaseDrainClaims(ctx, w.workflow.client, claims, outcome)
				count(&result.Released, released, err)
			},
			releaseAdopted: func(claim ClaimedItem, outcome ReleaseResult) {
				_, _ = releaseDrainClaims(ctx, w.workflow.client, []ClaimedItem{claim}, outcome)
			},
			onErr: func(err error) {
				count(&result.Applied, 0, err)
			},
		}
		batch.hold(jobs)
		batch.run(ctx, opts.Concurrency)
		mu.Lock()
		batchErr := firstErr
		mu.Unlock()
		if batchErr != nil {
			return result, batchErr
		}
	}
	return result, nil
}

func isFIFOStatePolicy(policy FlowStatePolicy) bool {
	mode, err := flowStateModeCommandToken(policy.Mode)
	return err == nil && mode == string(FlowStateModeFIFO)
}
