package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
)

// Outcome is what a [WorkflowHandler] decides about its Flow. Make one with
// [TransitionTo], [CompleteWith], [RetryWith], [FailWith], [ReleaseWith] or
// [WaitForChildren].
type Outcome interface {
	kind() string
}

// TransitionResult moves the Flow to another state. [TransitionTo] makes one;
// set the other fields when you need them.
type TransitionResult struct {
	// ToState is the state to go to. A worker must have a handler for it,
	// unless the Flow waits there for a signal.
	ToState string
	// Payload is a new payload for the next state; nil keeps the old one.
	Payload any
	// RunAtMS is the earliest time the next state may run, in milliseconds
	// since 1970; 0 means now.
	RunAtMS int64
	// Priority is a new priority, 0 to 2, where 2 goes first; nil keeps the old
	// one.
	Priority *int64
	// StateMeta holds facts about the next state, up to 16, which queries can
	// filter by.
	StateMeta map[string]any
	NamedValues
}

func (TransitionResult) kind() string { return "transition" }

// CompleteResult ends the Flow as completed. [CompleteWith] makes one; set the
// other fields when you need them.
type CompleteResult struct {
	// Result is what the Flow produced; a caller reads it with [Client.Get].
	Result any
	// Payload replaces the payload; nil keeps it.
	Payload any
	// TTLMS keeps the Flow readable for this many milliseconds from now,
	// instead of the time the policy of the type gives.
	TTLMS *int64
	// StateMeta holds facts about the end, up to 16, which queries can filter
	// by.
	StateMeta map[string]any
	NamedValues
}

func (CompleteResult) kind() string { return "complete" }

// RetryResult has the state tried again later. [RetryWith] makes one; set the
// other fields when you need them.
type RetryResult struct {
	// Error is what went wrong. It is kept with the Flow.
	Error any
	// Payload replaces the payload for the next attempt; nil keeps it.
	Payload any
	// RunAtMS is the time of the next attempt, in milliseconds since 1970, for
	// example from a Retry-After header. 0 waits as the policy of the type
	// says.
	RunAtMS int64
	// StateMeta holds facts about the state, up to 16, which queries can filter
	// by.
	StateMeta map[string]any
	// AttributesMerge sets these attributes and leaves the others.
	AttributesMerge map[string]any
	// AttributesDelete removes the attributes with these names.
	AttributesDelete []string
}

func (RetryResult) kind() string { return "retry" }

// FailResult ends the Flow as failed, without another try. [FailWith] makes
// one; set the other fields when you need them.
type FailResult struct {
	// Error is what went wrong. It is kept with the Flow.
	Error any
	// Payload replaces the payload; nil keeps it.
	Payload any
	// TTLMS keeps the Flow readable for this many milliseconds from now,
	// instead of the time the policy of the type gives.
	TTLMS *int64
	// StateMeta holds facts about the end, up to 16, which queries can filter
	// by.
	StateMeta map[string]any
	NamedValues
}

func (FailResult) kind() string { return "fail" }

// TransitionTo moves the Flow to another state, where the handler of that state
// goes on. payload is the input of that state; nil keeps the old one.
//
//	workflow.State("paid", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
//		// pack the order here
//		return ferricstore.TransitionTo("packed", nil), nil
//	})
//
// To wait before the next state, set RunAtMS:
//
//	next := ferricstore.TransitionTo("ask_for_review", nil)
//	next.RunAtMS = time.Now().Add(72 * time.Hour).UnixMilli()
func TransitionTo(state string, payload any) TransitionResult {
	return TransitionResult{ToState: state, Payload: payload}
}

// CompleteWith ends the Flow as completed and keeps result with it. result may
// be nil.
//
//	workflow.State("packed", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
//		return ferricstore.CompleteWith("parcel 88123"), nil
//	})
func CompleteWith(result any) CompleteResult {
	return CompleteResult{Result: result}
}

// RetryWith has the state tried again later, and keeps err with the Flow.
// Returning an error from the handler does the same. Use RetryWith when you
// know the time to try again.
//
//	workflow.State("notify", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
//		if err := sendEmail(ctx, w.Payload()); err != nil {
//			again := ferricstore.RetryWith(err.Error())
//			again.RunAtMS = time.Now().Add(10 * time.Minute).UnixMilli()
//			return again, nil
//		}
//		return ferricstore.CompleteWith(nil), nil
//	})
//
// err may be a text or a map. An error value itself is refused unless the
// client's [Codec] can encode it, so pass err.Error().
func RetryWith(err any) RetryResult {
	return RetryResult{Error: err}
}

// FailWith ends the Flow as failed, for errors that no second try can mend: a
// card that was declined, an address that does not exist. err is kept with the
// Flow.
//
//	workflow.State("charge", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
//		if w.Payload() == nil {
//			return ferricstore.FailWith("the order has no amount"), nil
//		}
//		receipt, err := chargeCard(ctx, w.ID())
//		if err != nil {
//			return nil, err // try again later
//		}
//		return ferricstore.CompleteWith(receipt), nil
//	})
func FailWith(err any) FailResult {
	return FailResult{Error: err}
}

// WorkflowHandler does the work of one state and says what happens next. An
// error follows the [ErrorPolicy] of the worker, which tries again unless you
// say otherwise. Returning nil without an error fails the Flow for good with
// "workflow handler returned nil or unknown outcome"; an invalid outcome (such
// as a priority on a FIFO state) or a value the codec or frame size limit
// cannot store likewise fails only that Flow and lets the worker continue,
// unless [ErrorPolicy] is [ErrorPolicyReturn], which stops the worker with the
// error.
//
//	var ship ferricstore.WorkflowHandler = func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
//		return ferricstore.TransitionTo("shipped", nil), nil
//	}
//
// ctx is cancelled when the worker is stopped, so pass it on.
type WorkflowHandler func(context.Context, WorkflowContext) (Outcome, error)

// WorkflowContext is the Flow a [WorkflowHandler] works on: its id, payload and
// values, and durable steps with [WorkflowContext.Step].
type WorkflowContext struct {
	// Client is the client of the worker, for other commands.
	Client *Client
	// Job is the Flow as it was claimed, with all its fields.
	Job FlowRecord
	// StateName is the state whose handler runs.
	StateName string
	state     *workflowContextState
}

// ID returns the id of the Flow. Use it as an idempotency key for other
// systems, together with the name of the state.
func (c WorkflowContext) ID() string { return c.currentJob().ID }

// Type returns the type of the Flow, such as "order".
func (c WorkflowContext) Type() string { return c.currentJob().Type }

// State returns the state the handler works on, such as "paid". The Flow itself
// is "running" while it is claimed.
func (c WorkflowContext) State() string {
	if runState := c.currentJob().RunState; runState != "" {
		return runState
	}
	if c.StateName != "" {
		return c.StateName
	}
	return c.currentJob().State
}

// PartitionKey returns the partition of the Flow.
func (c WorkflowContext) PartitionKey() string { return c.currentJob().PartitionKey }

// Payload returns the payload, decoded by the client's [Codec]. With the
// default [RawCodec] a text is a []byte.
func (c WorkflowContext) Payload() any { return c.currentJob().Payload }

// Value returns a named value that came with the claim, or nil when the Flow has
// none of that name. Name the values that the handlers read in ClaimValues of the
// [WorkerOptions]:
//
//	workflow.State("paid", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
//		if w.Value("address") == nil {
//			return ferricstore.TransitionTo("ask_address", nil), nil
//		}
//		return ferricstore.TransitionTo("ship", nil), nil
//	})
//	worker := workflow.Worker("orders-1", nil, ferricstore.WorkerOptions{ClaimValues: []string{"address"}})
//
// Read a value that is needed now and then with [Client.Get] instead.
func (c WorkflowContext) Value(name string) any {
	return c.currentJob().Values[name]
}

// WorkflowClient makes [Workflow] values for work that passes through several
// states. For work with one step a [QueueClient] is enough.
type WorkflowClient struct {
	client *Client
}

// NewWorkflowClient returns a [WorkflowClient] that uses client. It opens no
// connection of its own, so close client when you are done.
//
//	orders := ferricstore.NewWorkflowClient(client).Workflow("order", "paid")
func NewWorkflowClient(client *Client) *WorkflowClient {
	return &WorkflowClient{client: client}
}

// Workflow describes one type of Flow with the state it starts in. Add a
// handler for each state, then start Flows and run workers. Nothing is sent to
// the server yet.
//
//	orders := ferricstore.NewWorkflowClient(client).Workflow("order", "paid").
//		State("paid", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
//			return ferricstore.TransitionTo("ship", nil), nil
//		}).
//		State("ship", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
//			return ferricstore.CompleteWith("shipped"), nil
//		})
//	_, err := orders.Start(ctx, "order-2001", "2 books", ferricstore.CreateOptions{})
func (c *WorkflowClient) Workflow(flowType, initialState string) *Workflow {
	return &Workflow{
		client:        c.client,
		Type:          flowType,
		InitialState:  initialState,
		handlers:      map[string]WorkflowHandler{},
		statePolicies: map[string]FlowStatePolicy{},
	}
}

// Workflow is a type of Flow whose work passes through states, each with a
// handler. After each state the server has stored where the Flow stands, so a
// crash costs one state and not the whole order.
type Workflow struct {
	client *Client
	// Type is the type of its Flows, such as "order".
	Type string
	// InitialState is the state new Flows start in.
	InitialState     string
	handlers         map[string]WorkflowHandler
	statePolicies    map[string]FlowStatePolicy
	configurationErr error
}

// State sets the handler of one state and returns the workflow, so that calls
// can follow each other. An optional policy holds the retry rules of this
// state, or FIFO order; [Workflow.InstallPolicy] sends it to the server.
//
//	workflow.State("charge", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
//		receipt, err := chargeCard(ctx, w.ID()+":charge")
//		if err != nil {
//			return nil, err
//		}
//		return ferricstore.TransitionTo("ship", receipt), nil
//	}, ferricstore.FlowStatePolicy{Retry: &ferricstore.RetryPolicy{MaxRetries: 3}})
//
// A mistake, such as a second handler for the same state, is reported by the
// next call that returns an error: Start, InstallPolicy or RunOnce.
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

// InstallPolicy sends the rules of this type to the server: those in opt and
// those given to [Workflow.State]. Do it when you deploy or when the service
// starts, before the first worker.
//
//	_, err := workflow.InstallPolicy(ctx, ferricstore.PolicyOptions{
//		Retry:             &ferricstore.RetryPolicy{MaxRetries: 5, ExhaustedTo: "needs_help"},
//		IndexedAttributes: []string{"region"},
//	})
//
// It replaces the whole policy of the type; set Replace to false in opt to
// change only what you give. A state may not have two different policies, one
// in opt and one in State.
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
	if left.MaxRunning != right.MaxRunning ||
		left.RetentionTTLMS != right.RetentionTTLMS ||
		left.HistoryMaxEvents != right.HistoryMaxEvents {
		return false
	}
	if left.Retry == nil || right.Retry == nil {
		return left.Retry == nil && right.Retry == nil
	}
	return *left.Retry == *right.Retry
}

// Start creates one Flow of this workflow in its first state. id names it:
// choose one that comes from your data, such as the number of the order, so
// that it cannot start twice. opt adds the rest; its ID, Type, State and
// Payload are replaced.
//
//	_, err := workflow.Start(ctx, "order-2002", map[string]any{"books": 3}, ferricstore.CreateOptions{
//		PartitionKey: "tenant-a",
//		Attributes:   map[string]any{"region": "eu"},
//	})
//
// It returns nil and no error, unless opt.ReturnRecord asks for the new Flow.
// An id that is taken gives "ERR flow already exists". A first state with FIFO
// order needs a PartitionKey and takes no Priority.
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

// Worker returns a worker for the states you name, or for all states with a
// handler when states is nil. Name states when some need other machines, such
// as those with a GPU.
//
//	encoder := workflow.Worker("gpu-1", []string{"encode"}, ferricstore.WorkerOptions{
//		BatchSize: 1, LeaseMS: 600_000,
//	})
//	_, err := encoder.RunForever(ctx, time.Second)
//
// Every state must have a handler, or RunOnce returns an error. The worker puts a
// Flow back that another worker left in a state you did not name. Nothing runs
// until you call [WorkflowWorker.RunForever], [WorkflowWorker.Start] or
// [WorkflowWorker.RunOnce].
func (w *Workflow) Worker(worker string, states []string, opts WorkerOptions) *WorkflowWorker {
	if len(states) == 0 {
		for state := range w.handlers {
			states = append(states, state)
		}
		slices.Sort(states)
	}
	opts.States = states
	opts = snapshotWorkerOptions(opts)
	if opts.WorkerPool != nil && opts.WorkerPool.Worker == "" {
		opts.WorkerPool.Worker = resolveWorkerPoolMemberName("", worker)
	}
	return &WorkflowWorker{workflow: w, Worker: worker, Options: opts}
}

// WorkflowWorkerResult counts what a workflow worker did.
type WorkflowWorkerResult struct {
	// Claimed is how many Flows it took.
	Claimed int
	// Applied is how many outcomes it stored: moves, ends and retries.
	Applied int
	// ClaimCalls is how many times it asked for work, once for each state in
	// each round.
	ClaimCalls int
	// Released is how many Flows it handed back without counting an attempt,
	// with those that a crashed worker had left in a state of other workers.
	Released int
	// Lost is how many were no longer its own when it was done with them, as
	// another worker had taken them over or somebody had cancelled them. Their
	// work may be done twice.
	Lost int
}

// WorkflowWorker claims Flows of a [Workflow] and runs the handler of the state
// each one is in. Make one with [Workflow.Worker].
type WorkflowWorker struct {
	workflow *Workflow
	// Worker is its name, for the history and logs.
	Worker string
	// Options says what it claims and how it runs. States holds the states it
	// was made for.
	Options WorkerOptions
}

// RunOnce claims one batch of each state, runs the handlers and stores what
// they decided. A Flow that moves to a state later in the list is handled in
// the same call. Use it in tests.
//
//	for {
//		done, err := workflow.Worker("test", nil, ferricstore.WorkerOptions{}).RunOnce(ctx)
//		if err != nil {
//			return err
//		}
//		if done.Claimed == 0 {
//			break // nothing is due any more
//		}
//	}
//
// With no error of the server it returns nil, also when a handler failed or
// returned an outcome that could not be encoded, exceeded the request size
// limit, or was locally invalid: that error is kept with the Flow so the worker
// can go on (unless ErrorPolicy is [ErrorPolicyReturn]). Pre-send transport,
// auth, backpressure and closed-client errors are returned instead of failing
// Flows. A Flow that another worker took over is no error either, but counted
// as Lost.
func (w *WorkflowWorker) RunOnce(ctx context.Context) (WorkflowWorkerResult, error) {
	result, done := w.runOnce(ctx, nil, nil, nil)
	return result, done.err
}

func (w *WorkflowWorker) runOnce(ctx context.Context, drain *workerDrain, login *workerLoginKeeper, pool *workerPoolKeeper) (WorkflowWorkerResult, turn) {
	if w.workflow.configurationErr != nil {
		return WorkflowWorkerResult{}, turn{err: w.workflow.configurationErr}
	}
	if len(w.Options.States) == 0 {
		return WorkflowWorkerResult{}, turn{err: errors.New("workflow worker requires at least one state")}
	}
	opts, err := w.Options.withDefaults()
	if err != nil {
		return WorkflowWorkerResult{}, turn{err: err}
	}
	for _, stateName := range opts.States {
		if w.workflow.handlers[stateName] == nil {
			return WorkflowWorkerResult{}, turn{err: errors.New("no workflow handler for state " + stateName)}
		}
	}
	if len(opts.PreferStates) > 0 || opts.PreferStatesFunc != nil {
		return w.runOnceMultiState(ctx, drain, login, pool, opts)
	}
	result := WorkflowWorkerResult{}
	for _, stateName := range opts.States {
		if drain.draining() {
			break
		}
		claim := opts.claim(w.workflow.Type, w.Worker)
		claim.State = stateName
		if pool != nil || opts.WorkerPool != nil {
			preferPartitions, err := opts.resolveWorkerPreferPartitions(ctx, w.workflow.client, w.Worker, pool, 0)
			if err != nil {
				return result, turn{claimed: result.Claimed, err: err}
			}
			claim.PreferPartitions = preferPartitions
		}
		jobs, calls, err := claimWithinLimit(ctx, w.workflow.client, claim)
		result.ClaimCalls += calls
		result.Claimed += len(jobs)
		if err != nil {
			return result, turn{claimed: result.Claimed, err: err}
		}
		if len(jobs) == 0 {
			continue
		}
		login.observeClaimedFlows(jobs, opts.leaseMS())
		batch, final := w.runBatch(ctx, drain, opts, stateName, jobs)
		result.Applied += batch.Applied
		result.Released += batch.Released
		result.Lost += batch.Lost
		if final.err != nil {
			final.claimed = result.Claimed
			return result, final
		}
	}
	return result, turn{claimed: result.Claimed}
}

func (w *WorkflowWorker) runOnceMultiState(
	ctx context.Context,
	drain *workerDrain,
	login *workerLoginKeeper,
	pool *workerPoolKeeper,
	opts WorkerOptions,
) (WorkflowWorkerResult, turn) {
	if drain.draining() {
		return WorkflowWorkerResult{}, turn{}
	}
	claim := opts.claim(w.workflow.Type, w.Worker)
	if pool != nil || opts.WorkerPool != nil {
		preferPartitions, err := opts.resolveWorkerPreferPartitions(ctx, w.workflow.client, w.Worker, pool, len(claim.PreferStates))
		if err != nil {
			return WorkflowWorkerResult{}, turn{err: err}
		}
		claim.PreferPartitions = preferPartitions
	}
	asked := ""
	if len(opts.States) == 1 {
		claim.State = opts.States[0]
		asked = opts.States[0]
	} else {
		claim.States = opts.States
	}
	jobs, calls, err := claimWithinLimit(ctx, w.workflow.client, claim)
	result := WorkflowWorkerResult{Claimed: len(jobs), ClaimCalls: calls}
	if err != nil || len(jobs) == 0 {
		return result, turn{claimed: result.Claimed, err: err}
	}
	login.observeClaimedFlows(jobs, opts.leaseMS())
	batch, final := w.runBatch(ctx, drain, opts, asked, jobs)
	result.Applied = batch.Applied
	result.Released = batch.Released
	result.Lost = batch.Lost
	final.claimed = result.Claimed
	return result, final
}

// runBatch runs the handlers of the Flows of one claim, and stores what they
// decided. A refusal of one does not keep the others from their turn.
func (w *WorkflowWorker) runBatch(
	ctx context.Context,
	drain *workerDrain,
	opts WorkerOptions,
	stateName string,
	jobs []FlowRecord,
) (WorkflowWorkerResult, turn) {
	client := w.workflow.client
	var settled settlement
	var applied atomic.Int64
	batch := &heldBatch{
		drain:       drain,
		workflow:    true,
		leaseMS:     opts.renewedLeaseMS(),
		stepLeaseMS: opts.leaseMS(),
		extend:      client.keepClaim(opts.leaseMS()),
		onLost:      settled.refused,
		handle: func(handlerCtx context.Context, job *heldJob) func() {
			state, handler := w.handlerFor(job.record, stateName, opts.States)
			if handler == nil {
				return func() { settled.gaveBack(w.putBack(ctx, job.record, state)) }
			}
			handled := w.invoke(handlerCtx, job, state, handler)
			return func() {
				if outcome, ok := handled.release(); ok {
					settled.gaveBack(releaseClaims(ctx, client, []ClaimedItem{job.claim()}, outcome))
				} else if w.settle(ctx, handled, opts.ErrorPolicy, &settled) {
					applied.Add(1)
				}
			}
		},
		release: func(claims []ClaimedItem, outcome ReleaseResult) {
			settled.gaveBack(releaseDrainClaims(ctx, client, claims, outcome))
		},
		releaseAdopted: func(claim ClaimedItem, outcome ReleaseResult) {
			_, _ = releaseDrainClaims(ctx, client, []ClaimedItem{claim}, outcome)
		},
		onErr: settled.refused,
	}
	batch.hold(jobs)
	batch.run(ctx, opts.Concurrency)
	result := WorkflowWorkerResult{Applied: int(applied.Load())}
	var done turn
	result.Lost, result.Released, done.err, done.final = settled.outcome(opts.Logger, w.Worker)
	return result, done
}

func isFIFOStatePolicy(policy FlowStatePolicy) bool {
	mode, err := flowStateModeCommandToken(policy.Mode)
	return err == nil && mode == string(FlowStateModeFIFO)
}
