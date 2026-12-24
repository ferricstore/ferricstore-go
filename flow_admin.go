package ferricstore

import "context"

// EffectResult is one effect as the server wrote it down: something a Flow does
// outside, such as charging a card. See [Client.EffectReserve].
type EffectResult struct {
	// ID is the id of the record itself, when the server sends one. Find an
	// effect by FlowID and EffectKey instead.
	ID string
	// FlowID is the Flow that the effect belongs to.
	FlowID string
	// PartitionKey is the partition of the Flow. A Flow created without one has
	// a key the server made up, such as "__flow_auto__:219".
	PartitionKey string
	// FlowType is the type of the Flow, such as "order".
	FlowType string
	// State is the state of the Flow when the effect was written down, usually
	// "running".
	State string
	// EffectKey is the name of the effect within its Flow, such as "charge".
	EffectKey string
	// EffectType is the kind of effect, such as "payment".
	EffectType string
	// Status is how far it got: "reserved", "confirmed", "failed" or
	// "compensated". The last three are final.
	Status string
	// Decision is what this call changed. After [Client.EffectReserve] it is
	// "reserved", so do the work now, or "already_reserved", so an earlier try
	// got this far. After the other calls it is the new Status, or
	// "already_applied" when the same was said before. [Client.EffectGet]
	// leaves it empty.
	Decision string
	// Scope is the GovernanceScope the effect was reserved with, when the
	// server sends it.
	Scope string
	// ExternalID is what the other system calls it, such as the id of the
	// charge.
	ExternalID string
	// Error is why it failed, as given to [Client.EffectFail].
	Error string
	// Reason is why it was undone, as given to [Client.EffectCompensate].
	Reason string
	// OperationDigest is the hash of what was to be done.
	OperationDigest string
	// IdempotencyKey is the key that was given to the other system.
	IdempotencyKey string
	// PolicyHash says which rules of the type's policy were in force, for an
	// audit.
	PolicyHash string
	// PolicyVersion is the version of those rules, when the policy has one.
	PolicyVersion string
	// LatencyMS is how long it took in milliseconds, as you reported it, or 0.
	LatencyMS int64
	// CreatedAtMS is when the effect was first written down, in milliseconds
	// since 1970.
	CreatedAtMS int64
	// UpdatedAtMS is when it last changed.
	UpdatedAtMS int64
	// ReservedAtMS is when it was reserved.
	ReservedAtMS int64
	// ConfirmedAtMS is when it was confirmed, or 0.
	ConfirmedAtMS int64
	// FailedAtMS is when it was reported as failed, or 0.
	FailedAtMS int64
	// CompensatedAtMS is when it was reported as undone, or 0.
	CompensatedAtMS int64
	// Raw is the whole answer of the server, for fields this type has no name
	// for.
	Raw map[string]any
}

// EffectReserveOptions says what a Flow is about to do outside. See
// [Client.EffectReserve].
//
//	fence := job.FencingToken
//	effect, err := client.EffectReserve(ctx, job.ID, "charge", "payment", ferricstore.EffectReserveOptions{
//		PartitionKey:    job.PartitionKey,
//		LeaseToken:      job.LeaseToken,
//		FencingToken:    &fence,
//		OperationDigest: "sha256-of-40-EUR-to-shop-7",
//		IdempotencyKey:  job.ID + ":charge",
//	})
type EffectReserveOptions struct {
	// PartitionKey is the partition of the Flow, from the claim. Leave it empty
	// only for a Flow created without one.
	PartitionKey string
	// LeaseToken is required: it comes from the claim and proves that you hold
	// the Flow.
	LeaseToken string
	// FencingToken is required and comes from the claim too.
	FencingToken *int64
	// OperationDigest is a hash of what will be done, such as the amount and
	// the account. It is required. The same effect key with another digest is
	// refused, so a retry cannot charge another amount.
	OperationDigest string
	// IdempotencyKey is the key you will give the other system. The server
	// requires it unless the policy of the Flow's type says otherwise.
	IdempotencyKey string
	// GovernanceScope names the group the effect belongs to in the ledger, such
	// as "tenant-a:payments". It may be left out.
	GovernanceScope string
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS *int64
}

// EffectStatusOptions says how an effect ended. [Client.EffectConfirm],
// [Client.EffectFail] and [Client.EffectCompensate] take it.
//
//	fence := job.FencingToken
//	took := int64(420)
//	done := ferricstore.EffectStatusOptions{
//		PartitionKey: job.PartitionKey,
//		LeaseToken:   job.LeaseToken,
//		FencingToken: &fence,
//		ExternalID:   "ch_9",
//		LatencyMS:    &took,
//	}
type EffectStatusOptions struct {
	// PartitionKey is the partition of the Flow, as when reserving.
	PartitionKey string
	// LeaseToken is required and comes from the claim.
	LeaseToken string
	// FencingToken is required and comes from the claim.
	FencingToken *int64
	// ExternalID is what the other system calls it, such as the id of the
	// charge. Keep it: it is how you find the charge again.
	ExternalID string
	// Error is why it failed. Use it with [Client.EffectFail].
	Error string
	// Reason is why it was undone. Use it with [Client.EffectCompensate].
	Reason string
	// LatencyMS is how long the other system took, in milliseconds.
	LatencyMS *int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS *int64
}

// EffectReserve writes down that a Flow is about to do something outside that
// must not happen twice, such as charging a card or sending a contract. A
// worker can crash after the charge and before it said so; the next worker then
// finds the note and knows it has to ask first.
//
// effectKey names the effect within the Flow and effectType says what kind it
// is. You must hold the Flow.
//
//	fence := job.FencingToken
//	effect, err := client.EffectReserve(ctx, job.ID, "charge", "payment", ferricstore.EffectReserveOptions{
//		PartitionKey: job.PartitionKey, LeaseToken: job.LeaseToken, FencingToken: &fence,
//		OperationDigest: "sha256-of-40-EUR-to-shop-7",
//		IdempotencyKey:  job.ID + ":charge",
//	})
//	if err != nil {
//		return err
//	}
//	if effect.Decision == "already_reserved" && effect.Status == "confirmed" {
//		return nil // charged by an earlier try
//	}
//	charge, err := chargeCard(ctx, job.ID+":charge") // the same key each time
//
// When Decision is "already_reserved" and Status still "reserved", an earlier
// try stopped halfway: with the same idempotency key the provider tells you
// whether it charged. The same effect key with another OperationDigest is
// refused with "Effect key already exists with a different operation_digest".
//
// For work that needs only its result kept, [Client.Step] is less to write.
func (c *Client) EffectReserve(ctx context.Context, id, effectKey, effectType string, opt EffectReserveOptions) (EffectResult, error) {
	if err := validateEffectReserve(id, effectKey, effectType, opt); err != nil {
		return EffectResult{}, err
	}
	args := []any{"FLOW.EFFECT.RESERVE", id, "EFFECT_KEY", effectKey, "EFFECT_TYPE", effectType}
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	appendOpt(&args, "LEASE_TOKEN", opt.LeaseToken)
	appendInt64Ptr(&args, "FENCING", opt.FencingToken)
	appendOpt(&args, "OPERATION_DIGEST", opt.OperationDigest)
	appendOpt(&args, "IDEMPOTENCY_KEY", opt.IdempotencyKey)
	appendOpt(&args, "GOVERNANCE_SCOPE", opt.GovernanceScope)
	appendInt64Ptr(&args, "NOW", opt.NowMS)
	return effectResult(c.typedReply(ctx, args...))
}

// EffectConfirm says that a reserved effect was done, and keeps the other
// system's id for it. Said twice, it changes nothing and Decision is
// "already_applied".
//
//	fence := job.FencingToken
//	_, err := client.EffectConfirm(ctx, job.ID, "charge", ferricstore.EffectStatusOptions{
//		PartitionKey: job.PartitionKey, LeaseToken: job.LeaseToken, FencingToken: &fence,
//		ExternalID: "ch_9",
//	})
//
// The end is final: a confirmed effect cannot fail or be compensated later. To
// give the money back, reserve a new effect such as "refund".
func (c *Client) EffectConfirm(ctx context.Context, id, effectKey string, opt EffectStatusOptions) (EffectResult, error) {
	return c.effectStatus(ctx, "FLOW.EFFECT.CONFIRM", id, effectKey, opt)
}

// EffectFail says that a reserved effect was tried and did not happen, such as
// a declined card. Do not use it when you do not know: leave the effect
// reserved and let the next try ask the other system.
//
//	fence := job.FencingToken
//	_, err := client.EffectFail(ctx, job.ID, "charge", ferricstore.EffectStatusOptions{
//		PartitionKey: job.PartitionKey, LeaseToken: job.LeaseToken, FencingToken: &fence,
//		Error: "card declined",
//	})
//
// A failed effect is final. To try again with another card, reserve an effect
// with a new key, such as "charge-2".
func (c *Client) EffectFail(ctx context.Context, id, effectKey string, opt EffectStatusOptions) (EffectResult, error) {
	return c.effectStatus(ctx, "FLOW.EFFECT.FAIL", id, effectKey, opt)
}

// EffectCompensate says that a reserved effect was undone before it was
// confirmed, such as a hotel room that was held and let go.
//
//	fence := job.FencingToken
//	_, err := client.EffectCompensate(ctx, job.ID, "hold-room", ferricstore.EffectStatusOptions{
//		PartitionKey: job.PartitionKey, LeaseToken: job.LeaseToken, FencingToken: &fence,
//		Reason: "the customer cancelled",
//	})
//
// An effect that was confirmed or failed is final, and compensating it gives
// the error "Effect is already terminal".
func (c *Client) EffectCompensate(ctx context.Context, id, effectKey string, opt EffectStatusOptions) (EffectResult, error) {
	return c.effectStatus(ctx, "FLOW.EFFECT.COMPENSATE", id, effectKey, opt)
}

// EffectGet reads one effect, or returns nil when the Flow has none of that
// key. It needs no lease, so a support page can show whether an order was
// charged.
//
//	charge, err := client.EffectGet(ctx, "order-1042", "charge", "tenant-a")
//	if err != nil {
//		return err
//	}
//	if charge != nil && charge.Status == "confirmed" {
//		fmt.Println("charged as", charge.ExternalID)
//	}
//
// partitionKey is the partition of the Flow, or "" for one created without.
// [Client.GovernanceLedger] lists all effects of a Flow with the refused ones.
func (c *Client) EffectGet(ctx context.Context, id, effectKey, partitionKey string) (*EffectResult, error) {
	if err := validateEffectGet(id, effectKey, partitionKey); err != nil {
		return nil, err
	}
	args := []any{"FLOW.EFFECT.GET", id, "EFFECT_KEY", effectKey}
	appendOpt(&args, "PARTITION", partitionKey)
	value, err := c.typedReply(ctx, args...)
	if err != nil || value == nil {
		return nil, err
	}
	result, err := effectResult(value, nil)
	return &result, err
}

func (c *Client) effectStatus(ctx context.Context, command, id, effectKey string, opt EffectStatusOptions) (EffectResult, error) {
	if err := validateEffectStatus(id, effectKey, opt); err != nil {
		return EffectResult{}, err
	}
	args := []any{command, id, "EFFECT_KEY", effectKey}
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	appendOpt(&args, "LEASE_TOKEN", opt.LeaseToken)
	appendInt64Ptr(&args, "FENCING", opt.FencingToken)
	appendOpt(&args, "EXTERNAL_ID", opt.ExternalID)
	appendOpt(&args, "ERROR", opt.Error)
	appendOpt(&args, "REASON", opt.Reason)
	appendInt64Ptr(&args, "LATENCY_MS", opt.LatencyMS)
	appendInt64Ptr(&args, "NOW", opt.NowMS)
	return effectResult(c.typedReply(ctx, args...))
}

// ApprovalResult is a question to a person and, once given, the answer. See
// [Client.ApprovalRequest].
type ApprovalResult struct {
	// ID is the id of the approval, as you chose it.
	ID string
	// FlowID is the Flow that asks.
	FlowID string
	// Scope is what it is about, such as "refunds".
	Scope string
	// Status is "pending", "approved", "rejected", or "expired" when nobody
	// answered in time.
	Status string
	// Reason is why the Flow asks.
	Reason string
	// RequestedBy is who or what asks, such as the name of an agent.
	RequestedBy string
	// Approver is who decided; empty while the approval is pending.
	Approver string
	// DecisionReason is why they decided so.
	DecisionReason string
	// Assignees are the people who were asked. The server does not check that
	// one of them decides.
	Assignees []string
	// PolicyHash is your note on the rule that made you ask.
	PolicyHash string
	// PolicyVersion is the version of that rule, as text.
	PolicyVersion string
	// RequestedAtMS is when it was asked, in milliseconds since 1970.
	RequestedAtMS int64
	// DecidedAtMS is when it was decided, or 0.
	DecidedAtMS int64
	// ExpiresAtMS is when it is too late to answer, or 0 for never.
	ExpiresAtMS int64
	// Raw is the whole answer of the server, for fields this type has no name
	// for.
	Raw map[string]any
}

// ApprovalRequestOptions says what a person has to decide. FlowID and Scope are
// required. See [Client.ApprovalRequest].
//
//	oneDay := int64(24 * time.Hour / time.Millisecond)
//	question := ferricstore.ApprovalRequestOptions{
//		FlowID:      "order-1042",
//		Scope:       "refunds",
//		Reason:      "a refund over 100 EUR",
//		RequestedBy: "support-agent",
//		Assignees:   []string{"ann", "bob"},
//		TimeoutMS:   &oneDay,
//	}
type ApprovalRequestOptions struct {
	// FlowID is the Flow that waits for the answer. It is required.
	FlowID string
	// Scope is what it is about, such as "refunds". It is required, and lists
	// can be filtered by it.
	Scope string
	// Reason is what the person reads before deciding.
	Reason string
	// RequestedBy is who or what asks.
	RequestedBy string
	// Assignees are the people who should decide, at most 1,000. They are for
	// your screen: the server does not check them.
	Assignees []string
	// PolicyHash is a note of your own on the rule that made you ask, for an
	// audit.
	PolicyHash string
	// PolicyVersion is the version of that rule: a text or a whole number of 0
	// or more.
	PolicyVersion any
	// TimeoutMS is how long there is to answer, in milliseconds. After that the
	// approval is "expired". Give this or ExpiresAtMS; with neither the
	// question stays open.
	TimeoutMS *int64
	// ExpiresAtMS is the time after which it is too late, in milliseconds since
	// 1970. It must lie in the future.
	ExpiresAtMS *int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS *int64
}

// ApprovalListOptions chooses approvals for [Client.ApprovalList] and records
// for [Client.GovernanceOverview]. An empty value returns all, up to 100.
//
//	pending := ferricstore.ApprovalListOptions{
//		Status: "pending",
//		Scope:  "refunds",
//		Limit:  ferricstore.Int(20),
//	}
type ApprovalListOptions struct {
	// Status keeps only "pending", "approved", "rejected" or "expired" ones;
	// empty keeps all.
	Status string
	// Scope keeps only this scope; empty keeps all.
	Scope string
	// PartitionKey is used as the scope when Scope is empty, for services that
	// name their scopes after partitions.
	PartitionKey string
	// FlowID keeps only the approvals of this Flow.
	FlowID string
	// Limit is the most to return; nil means 100, and more than 1,000 counts as
	// 1,000.
	Limit *int
}

// ApprovalRequest asks a person before a Flow goes on: may this refund be paid,
// may the agent send this mail. The server keeps the question, who answered,
// when and why.
//
// It moves nothing by itself. Put the Flow into a state that no worker claims,
// show the open questions with [Client.ApprovalList], and signal the Flow when
// a person has decided.
//
//	_, err := client.ApprovalRequest(ctx, "refund-1042", ferricstore.ApprovalRequestOptions{
//		FlowID:      "order-1042",
//		Scope:       "refunds",
//		Reason:      "250 EUR, the parcel was lost",
//		RequestedBy: "support-agent",
//		Assignees:   []string{"ann", "bob"},
//	})
//
// id is the approval's own id. One that is taken is refused, also for the same
// question, so read the approval with [Client.ApprovalGet] when a retry may
// have asked before.
func (c *Client) ApprovalRequest(ctx context.Context, id string, opt ApprovalRequestOptions) (ApprovalResult, error) {
	if err := validateApprovalRequest(id, opt); err != nil {
		return ApprovalResult{}, err
	}
	args := []any{"FLOW.APPROVAL.REQUEST", id}
	appendOpt(&args, "FLOW_ID", opt.FlowID)
	appendOpt(&args, "SCOPE", opt.Scope)
	appendOpt(&args, "REASON", opt.Reason)
	appendOpt(&args, "REQUESTED_BY", opt.RequestedBy)
	if opt.Assignees != nil {
		args = append(args, "ASSIGNEES", opt.Assignees)
	}
	appendOpt(&args, "POLICY_HASH", opt.PolicyHash)
	appendOpt(&args, "POLICY_VERSION", opt.PolicyVersion)
	appendInt64Ptr(&args, "TIMEOUT_MS", opt.TimeoutMS)
	appendInt64Ptr(&args, "EXPIRES_AT_MS", opt.ExpiresAtMS)
	appendInt64Ptr(&args, "NOW", opt.NowMS)
	return approvalResult(c.typedReply(ctx, args...))
}

// ApprovalApprove records that a person said yes. approver is required, reason
// may be empty, and nowMS replaces the client's clock in tests: pass nil.
//
//	// ann clicked "approve" on your page
//	_, err := client.ApprovalApprove(ctx, "refund-1042", "ann", "the parcel was lost", nil)
//	if err != nil {
//		return err
//	}
//	_, err = client.Signal(ctx, ferricstore.SignalOptions{
//		ID: "order-1042", PartitionKey: "tenant-a",
//		Signal: "refund_approved", TransitionTo: "refund",
//		IfStates: []string{"awaiting_approval"},
//	})
//
// The first answer counts. A second, different one gives an error such as
// "Approval refund-1042 already has terminal status rejected". The server does
// not check whether approver was one of the Assignees: do that in your own
// code.
func (c *Client) ApprovalApprove(ctx context.Context, id, approver, reason string, nowMS *int64) (ApprovalResult, error) {
	return c.approvalStatus(ctx, "FLOW.APPROVAL.APPROVE", id, approver, reason, nowMS)
}

// ApprovalReject records that a person said no. It works like
// [Client.ApprovalApprove]: approver is required, the first answer counts, and
// the Flow does not move until you signal it.
//
//	answer, err := client.ApprovalReject(ctx, "refund-1042", "bob", "the parcel arrived", nil)
//	if err != nil {
//		return err
//	}
//	fmt.Println(answer.Status, "by", answer.Approver)
func (c *Client) ApprovalReject(ctx context.Context, id, approver, reason string, nowMS *int64) (ApprovalResult, error) {
	return c.approvalStatus(ctx, "FLOW.APPROVAL.REJECT", id, approver, reason, nowMS)
}

func (c *Client) approvalStatus(ctx context.Context, command, id, approver, reason string, nowMS *int64) (ApprovalResult, error) {
	if err := validateApprovalDecision(id, approver, reason, nowMS); err != nil {
		return ApprovalResult{}, err
	}
	args := []any{command, id, "APPROVER", approver}
	appendOpt(&args, "REASON", reason)
	appendInt64Ptr(&args, "NOW", nowMS)
	return approvalResult(c.typedReply(ctx, args...))
}

// ApprovalGet reads one approval by its id, or returns nil when there is none.
// Use it in a worker that wants to be sure before it pays.
//
//	approval, err := client.ApprovalGet(ctx, "refund-1042")
//	if err != nil {
//		return err
//	}
//	if approval == nil || approval.Status != "approved" {
//		return errors.New("nobody approved this refund")
//	}
func (c *Client) ApprovalGet(ctx context.Context, id string) (*ApprovalResult, error) {
	if err := validateGovernanceRequiredText("id", id, maxGovernanceDimensionBytesV080); err != nil {
		return nil, err
	}
	value, err := c.typedReply(ctx, "FLOW.APPROVAL.GET", id)
	if err != nil || value == nil {
		return nil, err
	}
	result, err := approvalResult(value, nil)
	return &result, err
}

// ApprovalList returns approvals, the newest first: the to-do list of the
// people who decide.
//
//	open, err := client.ApprovalList(ctx, ferricstore.ApprovalListOptions{Status: "pending", Scope: "refunds"})
//	if err != nil {
//		return err
//	}
//	for _, question := range open {
//		fmt.Printf("%s: %s (asked by %s)\n", question.ID, question.Reason, question.RequestedBy)
//	}
func (c *Client) ApprovalList(ctx context.Context, opt ApprovalListOptions) ([]ApprovalResult, error) {
	if err := validateApprovalList(opt); err != nil {
		return nil, err
	}
	args := []any{"FLOW.APPROVAL.LIST"}
	appendOpt(&args, "STATUS", canonicalAdminEnum(opt.Status))
	appendGovernanceScopeFilter(&args, opt.Scope, opt.PartitionKey)
	appendOpt(&args, "FLOW_ID", opt.FlowID)
	appendIntPtr(&args, "LIMIT", opt.Limit)
	value, err := c.typedReply(ctx, args...)
	maps, err := mapListWithLimit(
		"FLOW.APPROVAL.LIST", opt.Limit,
		defaultFlowResponseLimitV080, maxClampedFlowListItemsV080,
		value, err,
	)
	if err != nil {
		return nil, err
	}
	out := make([]ApprovalResult, 0, len(maps))
	for _, item := range maps {
		result, err := approvalResultFromMap(item)
		if err != nil {
			return nil, err
		}
		out = append(out, result)
	}
	return out, nil
}

// GovernanceOverview is what [Client.GovernanceOverview] returns: open
// questions, budgets, limits and circuits at one moment.
type GovernanceOverview struct {
	// Counts says how many there are of each: "approvals", "pending_approvals",
	// "budgets", "limits", "circuits", "open_circuits" and
	// "half_open_circuits".
	Counts map[string]any
	// Approvals are the approvals that match.
	Approvals []ApprovalResult
	// Budgets are the budgets that match.
	Budgets []BudgetResult
	// Limits are the limits that match, with those that come from policies.
	Limits []LimitResult
	// Circuits are the circuits that match, open ones first.
	Circuits []CircuitBreakerStatus
	// Effects is empty with the current servers. Read effects of one Flow with
	// [Client.GovernanceLedger].
	Effects []EffectResult
	// Raw is the whole answer of the server, for fields this type has no name
	// for.
	Raw map[string]any
}

// GovernanceOverview reads approvals, budgets, limits and circuits in one
// request, for an operator's page. Limit counts for each of the four.
//
//	now, err := client.GovernanceOverview(ctx, ferricstore.ApprovalListOptions{Limit: ferricstore.Int(20)})
//	if err != nil {
//		return err
//	}
//	for _, circuit := range now.Circuits {
//		if circuit.Status == "open" {
//			slog.Warn("a service is switched off", "service", circuit.Scope)
//		}
//	}
//	for _, budget := range now.Budgets {
//		fmt.Printf("%s: %d of %d used\n", budget.Scope, budget.Used, budget.Limit)
//	}
func (c *Client) GovernanceOverview(ctx context.Context, opt ApprovalListOptions) (GovernanceOverview, error) {
	if err := validateApprovalList(opt); err != nil {
		return GovernanceOverview{}, err
	}
	args := []any{"FLOW.GOVERNANCE.OVERVIEW"}
	appendGovernanceScopeFilter(&args, opt.Scope, opt.PartitionKey)
	appendOpt(&args, "STATUS", canonicalAdminEnum(opt.Status))
	appendOpt(&args, "FLOW_ID", opt.FlowID)
	appendIntPtr(&args, "LIMIT", opt.Limit)
	value, err := c.typedReply(ctx, args...)
	if err == nil {
		value, err = normalizeGovernanceLimitLeaseKeys(value)
	}
	m, err := mapResult(value, err)
	if err != nil {
		return GovernanceOverview{}, err
	}
	for _, collection := range []string{"approvals", "budgets", "limits", "circuits", "effects"} {
		if err := validateDefaultedFlowResponseLimit(
			"FLOW.GOVERNANCE.OVERVIEW "+collection,
			m[collection],
			opt.Limit,
			defaultFlowResponseLimitV080,
			maxClampedFlowListItemsV080,
		); err != nil {
			return GovernanceOverview{}, err
		}
	}
	return governanceOverviewFromMap(m)
}

// CircuitBreakerStatus is one circuit: a switch that all workers can see, and
// that is open while a service is down. See [Client.CircuitOpen].
type CircuitBreakerStatus struct {
	// Scope is the name of the service, such as "stripe".
	Scope string
	// Status is "open" while the service must be left alone and "closed" while
	// it may be called. "half_open" means that a few trial calls are allowed.
	Status string
	// FailureThreshold is how many failures should open the circuit.
	FailureThreshold int64
	// OpenMS is how long the service is left alone, in milliseconds.
	OpenMS int64
	// OpenedAtMS is when the circuit was opened, in milliseconds since 1970.
	// After OpenedAtMS + OpenMS a worker may try again.
	OpenedAtMS int64
	// Failures is how many failures were counted.
	Failures int64
	// FailureCount is the same number under its other name.
	FailureCount int64
	// WindowMS is the time in which failures are counted together, or 0 when it
	// was not set.
	WindowMS int64
	// MinCalls is how many calls are needed before a failure rate says
	// anything, or 0.
	MinCalls int64
	// FailureRatePct is the share of failed calls that should open the circuit,
	// in percent, or 0.
	FailureRatePct int64
	// LatencyThresholdMS is the time after which a call counts as failed, in
	// milliseconds, or 0.
	LatencyThresholdMS int64
	// ErrorClasses are the kinds of error that count as a failure; empty when
	// all count.
	ErrorClasses []string
	// HalfOpenMaxProbes is how many trial calls may run at once.
	HalfOpenMaxProbes int64
	// HalfOpenSuccessThreshold is how many trial calls must succeed before the
	// circuit closes.
	HalfOpenSuccessThreshold int64
	// HalfOpenInFlight is how many trial calls run now.
	HalfOpenInFlight int64
	// HalfOpenSuccesses is how many trial calls have succeeded so far.
	HalfOpenSuccesses int64
	// HalfOpenStartedAtMS is when the trial calls began, or 0.
	HalfOpenStartedAtMS int64
	// LastFailureMS is when the last counted failure was, or 0.
	LastFailureMS int64
	// LastSuccessMS is when the last counted success was, or 0.
	LastSuccessMS int64
	// UpdatedAtMS is when the circuit last changed.
	UpdatedAtMS int64
	// Events are the last changes, the newest first, at most 64. Each has
	// "at_ms", "kind" and "status".
	Events []map[string]any
	// EventCount is how many entries Events has.
	EventCount int64
	// RetryAfterMS is how long to wait before the next try, when the server
	// says so, or 0.
	RetryAfterMS int64
	// Raw is the whole answer of the server, for fields this type has no name
	// for.
	Raw map[string]any
}

// CircuitOpenOptions says how long a circuit stays open, and keeps your rules
// for opening it, so that every worker reads the same ones. nil leaves a rule
// out. See [Client.CircuitOpenWithOptions].
//
//	fiveMinutes := int64(5 * time.Minute / time.Millisecond)
//	failures := int64(10)
//	rules := ferricstore.CircuitOpenOptions{OpenMS: &fiveMinutes, FailureThreshold: &failures}
type CircuitOpenOptions struct {
	// OpenMS is how long to leave the service alone, in milliseconds; nil means
	// 30,000.
	OpenMS *int64
	// FailureThreshold is how many failures should open the circuit; nil means
	// 5. Above 64 it needs FailureRatePct and MinCalls.
	FailureThreshold *int64
	// WindowMS is the time in which failures are counted together, in
	// milliseconds.
	WindowMS *int64
	// MinCalls is how many calls are needed before a failure rate says
	// anything, 1 to 64.
	MinCalls *int64
	// FailureRatePct is the share of failed calls that should open the circuit,
	// 1 to 100 percent.
	FailureRatePct *int64
	// LatencyThresholdMS is the time after which a call counts as failed, in
	// milliseconds.
	LatencyThresholdMS *int64
	// ErrorClasses are the kinds of error that count as a failure, at most
	// 1,000 names of 256 bytes; nil means all.
	ErrorClasses []string
	// HalfOpenMaxProbes is how many trial calls may run at once after OpenMS;
	// nil means 1.
	HalfOpenMaxProbes *int64
	// HalfOpenSuccessThreshold is how many trial calls must succeed before the
	// circuit closes; nil means 1.
	HalfOpenSuccessThreshold *int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS *int64
	// DeadlineMS is a time in milliseconds since 1970 after which the server
	// should not start on this request any more; nil means no such time.
	DeadlineMS *int64
}

// CircuitOpen tells all workers to leave a service alone for a while, because
// it is down or answers too slowly. scope names the service.
//
//	// The payment provider answers nothing but 503.
//	fiveMinutes := int64(5 * time.Minute / time.Millisecond)
//	_, err := client.CircuitOpen(ctx, "stripe", &fiveMinutes, nil, nil)
//
// It is a switch, not a guard: it blocks no claim and no call. Workers read it
// with [Client.CircuitGet] before they call the service. openMS nil means 30
// seconds, failureThreshold nil means 5, and nowMS is for tests. On FerricStore
// a type's policy can also have a circuit for one kind of effect; then failed
// effects open it, and [Client.EffectReserve] is refused while it is open.
func (c *Client) CircuitOpen(ctx context.Context, scope string, openMS, failureThreshold, nowMS *int64) (CircuitBreakerStatus, error) {
	return c.CircuitOpenWithOptions(ctx, scope, CircuitOpenOptions{
		OpenMS: openMS, FailureThreshold: failureThreshold, NowMS: nowMS,
	})
}

// CircuitOpenWithOptions is [Client.CircuitOpen] with all rules. Opening a
// circuit again replaces its rules and starts OpenMS anew.
//
//	oneMinute, failures, window := int64(60_000), int64(10), int64(30_000)
//	circuit, err := client.CircuitOpenWithOptions(ctx, "stripe", ferricstore.CircuitOpenOptions{
//		OpenMS:           &oneMinute,
//		FailureThreshold: &failures,
//		WindowMS:         &window,
//		ErrorClasses:     []string{"timeout", "http_5xx"},
//	})
//	if err != nil {
//		return err
//	}
//	fmt.Println(circuit.Scope, "is", circuit.Status)
func (c *Client) CircuitOpenWithOptions(ctx context.Context, scope string, opt CircuitOpenOptions) (CircuitBreakerStatus, error) {
	errorClasses, err := validateCircuitOpenOptions(scope, opt)
	if err != nil {
		return CircuitBreakerStatus{}, err
	}
	args := []any{"FLOW.CIRCUIT.OPEN", scope}
	appendInt64Ptr(&args, "OPEN_MS", opt.OpenMS)
	appendInt64Ptr(&args, "FAILURE_THRESHOLD", opt.FailureThreshold)
	appendInt64Ptr(&args, "WINDOW_MS", opt.WindowMS)
	appendInt64Ptr(&args, "MIN_CALLS", opt.MinCalls)
	appendInt64Ptr(&args, "FAILURE_RATE_PCT", opt.FailureRatePct)
	appendInt64Ptr(&args, "LATENCY_THRESHOLD_MS", opt.LatencyThresholdMS)
	if opt.ErrorClasses != nil {
		args = append(args, "ERROR_CLASSES", errorClasses)
	}
	appendInt64Ptr(&args, "HALF_OPEN_MAX_PROBES", opt.HalfOpenMaxProbes)
	appendInt64Ptr(&args, "HALF_OPEN_SUCCESS_THRESHOLD", opt.HalfOpenSuccessThreshold)
	appendInt64Ptr(&args, "NOW", opt.NowMS)
	appendInt64Ptr(&args, "DEADLINE_MS", opt.DeadlineMS)
	return circuitResult(c.typedReply(ctx, args...))
}

// CircuitClose says that the service is back, and workers may call it again.
// nowMS is for tests: pass nil.
//
//	_, err := client.CircuitClose(ctx, "stripe", nil)
func (c *Client) CircuitClose(ctx context.Context, scope string, nowMS *int64) (CircuitBreakerStatus, error) {
	if err := validateCircuitOperation(scope, nil, nil, nowMS); err != nil {
		return CircuitBreakerStatus{}, err
	}
	args := []any{"FLOW.CIRCUIT.CLOSE", scope}
	appendInt64Ptr(&args, "NOW", nowMS)
	return circuitResult(c.typedReply(ctx, args...))
}

// CircuitGet reads one circuit, or returns nil when it was never opened. Look
// at it before you call the service, and hand the Flow back when it is open:
//
//	circuit, err := client.CircuitGet(ctx, "stripe")
//	if err != nil {
//		return err
//	}
//	if circuit != nil && circuit.Status == "open" && time.Now().UnixMilli() < circuit.OpenedAtMS+circuit.OpenMS {
//		return errors.New("stripe is down, try later")
//	}
//
// Compare the time as here: an open circuit keeps the status "open" until
// someone closes it.
func (c *Client) CircuitGet(ctx context.Context, scope string) (*CircuitBreakerStatus, error) {
	if err := validateCircuitOperation(scope, nil, nil, nil); err != nil {
		return nil, err
	}
	value, err := c.typedReply(ctx, "FLOW.CIRCUIT.GET", scope)
	if err != nil || value == nil {
		return nil, err
	}
	result, err := circuitResult(value, nil)
	return &result, err
}
