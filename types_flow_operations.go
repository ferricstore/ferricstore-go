package ferricstore

// StartAndClaimOptions describes a Flow that [Client.StartAndClaim] creates and
// hands to the caller at once. ID, Type, InitialState and Worker are needed.
//
//	run, err := client.StartAndClaim(ctx, ferricstore.StartAndClaimOptions{
//		ID:           "chat-1042",
//		Type:         "assistant",
//		InitialState: "plan", // where another worker starts if this one crashes
//		Worker:       "web-7",
//		LeaseMS:      60_000,
//		Payload:      "Book me a table for two",
//	})
type StartAndClaimOptions struct {
	// ID is the name of the new Flow, up to 256 bytes.
	ID string
	// Type is the kind of work, up to 128 bytes.
	Type string
	// InitialState is the first step. The Flow is due again in this state if
	// the lease runs out.
	InitialState string
	// Worker is the name of the caller, which holds the Flow.
	Worker string
	// LeaseMS is how long the caller holds the Flow, in milliseconds; 0 means
	// 30,000.
	LeaseMS int64
	// Payload is the input of the work, encoded by the client's [Codec].
	Payload any
	// PartitionKey groups Flows, for example by tenant. When it is empty the
	// server chooses one from the id.
	PartitionKey string
	// ParentFlowID notes which Flow this one came from.
	ParentFlowID string
	// RootFlowID notes the Flow at the top of the family; empty means the Flow
	// itself.
	RootFlowID string
	// CorrelationID is your own id of the request or trace, for
	// [Client.ByCorrelation].
	CorrelationID string
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// Priority is 0, 1 or 2, for when the Flow becomes due again; nil means 0.
	Priority *int64
	// RetentionTTLMS is how long the Flow stays readable after it ended, in
	// milliseconds. nil takes it from the policy of the type.
	RetentionTTLMS *int64
	// MaxActiveMS gives up on the Flow this many milliseconds after its
	// creation. nil uses the policy of the type, and [FlowMaxActiveInfinity]
	// switches the limit off.
	MaxActiveMS any
	// Values are named values stored beside the payload.
	Values map[string]any
	// ValueRefs are named values that are already stored, as name and
	// reference.
	ValueRefs map[string]string
	// Attributes are facts to search by, such as "region".
	Attributes map[string]any
	// StateMeta holds facts about the first state.
	StateMeta map[string]any
}

// StepContinueOptions moves a held Flow to its next step without letting go of
// it.
//
//	next, err := client.StepContinue(ctx, ferricstore.StepContinueOptions{
//		ID: job.ID, LeaseToken: job.LeaseToken, FencingToken: job.FencingToken,
//		PartitionKey: job.PartitionKey,
//		FromState:    "collect", // the state the Flow was claimed from
//		ToState:      "render",
//		Payload:      "412 rows",
//	})
//
// In a workflow handler use [WorkflowContext.Advance] or [WorkflowContext.Step]
// instead: [Client.StepContinue] is deprecated.
type StepContinueOptions struct {
	// ID is the name of the Flow.
	ID string
	// LeaseToken is the token of the claim or of the last step.
	LeaseToken string
	// FromState is the step the Flow is at, its RunState.
	FromState string
	// ToState is the next step. It cannot be "running" or one of the ends.
	ToState string
	// FencingToken is the number of the claim or of the last step.
	FencingToken int64
	// LeaseMS is how long to hold the Flow from now, in milliseconds; 0 means
	// 30,000.
	LeaseMS int64
	// PartitionKey is the partition of the Flow, as the claim reported it. It
	// is needed for a Flow that was created in a named partition.
	PartitionKey string
	// Payload is a new payload, such as what this step found; nil keeps the old
	// one.
	Payload any
	// Worker is the name of a new owner; empty keeps the present one.
	Worker string
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// StateMeta holds facts about the state the Flow goes to, up to 16.
	StateMeta map[string]any
	NamedValues
}

// RunStepsItem names one Flow of [Client.RunStepsMany].
type RunStepsItem struct {
	// ID is the name of the Flow to write.
	ID string
	// PartitionKey is the group of this Flow; empty uses the PartitionKey of
	// the options.
	PartitionKey string
}

// RunStepsManyOptions describes finished work for [Client.RunStepsMany]. Give
// States or Steps.
//
//	err := client.RunStepsMany(ctx, ferricstore.RunStepsManyOptions{
//		Type:         "etl",
//		Worker:       "importer",
//		States:       []string{"extract", "load"},
//		PartitionKey: "2025",
//		Items:        []ferricstore.RunStepsItem{{ID: "etl-2025-01-01"}, {ID: "etl-2025-01-02"}},
//		Result:       "ok",
//	})
type RunStepsManyOptions struct {
	// Items are the Flows to write: up to 1,000 on FerricStore, and on
	// ferricstore2 up to 100,000 items, and as many items times steps.
	Items []RunStepsItem
	// Type is the kind of work of all items.
	Type string
	// States are the steps each Flow goes through, in order.
	States []string
	// Steps is the number of steps, up to 1,000, when their names do not
	// matter: "step_1", "step_2" and so on.
	Steps int
	// Worker is the name the history shows as the owner.
	Worker string
	// LeaseMS is the lease each step is written with, in milliseconds; 0 means
	// 30,000.
	LeaseMS int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// Payload is the payload of every Flow.
	Payload any
	// Result is the result of every Flow.
	Result any
	// PartitionKey is the group of the items that name none.
	PartitionKey string
	// RetentionTTLMS is how long the Flows stay readable, in milliseconds. nil
	// takes it from the policy of the type.
	RetentionTTLMS *int64
}

// SearchOptions says which Flows [Client.Search] finds: those with these
// attributes or state facts. PartitionKey and one condition are needed. The
// policy of the type must index what you search by; see [PolicyOptions].
//
//	found, err := client.Search(ctx, ferricstore.SearchOptions{
//		Type:         "order",
//		PartitionKey: "tenant-a",
//		Attributes:   map[string]any{"region": "eu"},
//		Rev:          ferricstore.Bool(true), // the latest changes first
//		Count:        ferricstore.Int(20),
//	})
type SearchOptions struct {
	// Type limits the search to one kind of work. It is needed for a search by
	// StateMeta.
	Type string
	// State limits the search to one state; empty finds every state.
	State string
	// PartitionKey is the partition to search; it is needed.
	PartitionKey string
	// Count is the most Flows to return, 1 to 100; nil means 100.
	Count *int
	// FromMS finds Flows that last changed at this time or later, in
	// milliseconds since 1970.
	FromMS *int64
	// ToMS finds Flows that last changed at this time or earlier.
	ToMS *int64
	// Rev set to true returns the latest changes first.
	Rev *bool
	// TerminalOnly set to true finds only Flows that have ended.
	TerminalOnly *bool
	// IncludeCold must stay nil or false: queries do not support it and the
	// call returns an error.
	IncludeCold *bool
	// ConsistentProjection must stay nil or false: queries do not support it
	// and the call returns an error.
	ConsistentProjection *bool
	// Attributes are the facts a Flow must have, such as "region": "eu".
	Attributes map[string]any
	// StateMeta holds the facts a Flow must have for a state: first the state,
	// then the name.
	StateMeta map[string]map[string]any
}

// PolicyOptions says how all Flows of a type behave: how they are retried, how
// long they may take, which states run in order and what can be searched. Set
// it once, when you deploy. What you leave out stays as it is, unless Replace
// is true.
//
//	_, err := client.SetPolicy(ctx, "order", ferricstore.PolicyOptions{
//		Retry:             &ferricstore.RetryPolicy{MaxRetries: 5, ExhaustedTo: "needs_help"},
//		MaxActiveMS:       int64(7 * 24 * 3600 * 1000), // give up after a week
//		IndexedAttributes: []string{"region"},          // so that Search can filter by it
//		StatePolicies: map[string]ferricstore.FlowStatePolicy{
//			"shipping": {Mode: ferricstore.FlowStateModeFIFO}, // one at a time per partition
//		},
//	})
//
// Combining RetentionTTLMS or HistoryMaxEvents with MaxRunning or MaxReleases
// sends the structured typed map form to ferricstore2.
type PolicyOptions struct {
	// MaxActiveMS ends a Flow as failed when it is older than this, in
	// milliseconds up to a year, or never with [FlowMaxActiveInfinity]. nil
	// keeps the present limit.
	MaxActiveMS any
	// MaxReleases is how often a Flow may be released, 0 to 1,000,000; past it
	// a release counts as a retry. Nil keeps the server's value, 100 at first.
	MaxReleases *int64
	// RetentionTTLMS is how long an ended Flow stays readable, in milliseconds;
	// 0 keeps the present time.
	RetentionTTLMS int64
	// HistoryMaxEvents is how many events of its history a Flow keeps; 0 keeps
	// the present number.
	HistoryMaxEvents int64
	// Retry is the retry policy of the type; nil keeps the present one.
	Retry *RetryPolicy
	// States holds retry policies for single states. Use StatePolicies when a
	// state also needs a Mode.
	States map[string]RetryPolicy
	// Replace true puts everything these options leave out back to its default.
	// False changes only what they name. Nil means false, except for
	// [Workflow.InstallPolicy], where it means true.
	Replace *bool
	// ExpectedGeneration changes the policy only if its generation is still
	// this, so that two deploys cannot overwrite each other. 0 means only if
	// there is none yet. A policy that has changed gives a
	// [StalePolicyGenerationError].
	ExpectedGeneration *int64
	// StatePolicies holds the policies of single states, with their Mode and
	// how many may run at once. A state may be in States or here, not in both.
	StatePolicies map[string]FlowStatePolicy
	// IndexedAttributes are up to 3 attribute names that searches and counts
	// can use. nil keeps the present ones, and an empty list removes them.
	IndexedAttributes []string
	// IndexedStateMeta is the one state fact that [Client.Search] can filter
	// by. Empty keeps the present one.
	IndexedStateMeta string
	// IndexedStateMetaSet sends IndexedStateMeta even when it is empty, clearing the index.
	IndexedStateMetaSet bool
	// Archive names the archive class in which finished Flows of this type are
	// kept in S3 once their retention ends (ferricstore2 0.2.18 or newer).
	// Type-level only: 1 to 32 lowercase ASCII letters, digits, or hyphens,
	// excluding "none". Leave empty (with ClearArchive false) to keep any
	// existing archive class unchanged.
	Archive string
	// ClearArchive removes any configured archive class from this type's policy
	// by sending ARCHIVE NONE (archive: null). Cannot be combined with Archive.
	ClearArchive bool
}

// CompleteOptions finishes one claimed Flow. ID and the two tokens of the claim
// are needed.
//
//	_, err := client.Complete(ctx, ferricstore.CompleteOptions{
//		ID: job.ID, LeaseToken: job.LeaseToken, FencingToken: job.FencingToken,
//		PartitionKey: job.PartitionKey,
//		Result:       "s3://videos/film-7.mp4",
//	})
type CompleteOptions struct {
	// ID is the name of the claimed Flow.
	ID string
	// LeaseToken is the token the claim gave. A lease that ran out is refused
	// with "ERR stale flow lease".
	LeaseToken string
	// FencingToken is the number the claim gave together with the lease token.
	FencingToken int64
	// PartitionKey is the partition of the Flow, as the claim reported it. It
	// is needed for a Flow that was created in a named partition.
	PartitionKey string
	// Result is what came out, encoded by the client's [Codec]. nil stores
	// none.
	Result any
	// Payload replaces the payload; nil keeps it.
	Payload any
	// TTLMS keeps the Flow readable for this many milliseconds from now,
	// instead of the time the policy of the type gives.
	TTLMS *int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// ReturnRecord makes the call return the Flow after the change, which costs
	// a second request.
	ReturnRecord bool
	// StateMeta holds facts about the end state, up to 16.
	StateMeta map[string]any
	NamedValues
}

// TransitionOptions moves one Flow to another state. ID, FromState and ToState
// are needed; a Flow that you hold also needs its two tokens.
//
//	_, err := client.Transition(ctx, ferricstore.TransitionOptions{
//		ID: job.ID, LeaseToken: job.LeaseToken, FencingToken: job.FencingToken,
//		PartitionKey: job.PartitionKey,
//		FromState:    "running", // a claimed Flow is running, whatever it was claimed from
//		ToState:      "packed",
//		RunAtMS:      now.Add(time.Hour).UnixMilli(), // the courier comes in an hour
//	})
type TransitionOptions struct {
	// ID is the name of the Flow.
	ID string
	// FromState is the state the Flow must be in now. That is "running" for a
	// claimed Flow.
	FromState string
	// ToState is the state it goes to. It cannot be "running" or one of the
	// ends, which have calls of their own.
	ToState string
	// LeaseToken is the token of the claim. Leave it empty for a Flow that
	// nobody holds.
	LeaseToken string
	// FencingToken is the current number of the Flow, from the claim or from
	// [Client.Get]. It is 0 before the first claim.
	FencingToken int64
	// PartitionKey is the partition of the Flow, as the claim reported it. It
	// is needed for a Flow that was created in a named partition.
	PartitionKey string
	// Payload is a new payload for the next state; nil keeps the old one.
	Payload any
	// RunAtMS is the earliest time a worker gets the Flow in the new state, in
	// milliseconds since 1970. 0 means now.
	RunAtMS int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// Priority is a new priority, 0 to 2; nil keeps the present one.
	Priority *int64
	// ReturnRecord makes the call return the Flow after the change, which costs
	// a second request.
	ReturnRecord bool
	// StateMeta holds facts about the state the Flow goes to, up to 16.
	StateMeta map[string]any
	NamedValues
}

// RetryOptions puts one claimed Flow back for another attempt. ID and the two
// tokens of the claim are needed.
//
//	_, err := client.Retry(ctx, ferricstore.RetryOptions{
//		ID: job.ID, LeaseToken: job.LeaseToken, FencingToken: job.FencingToken,
//		PartitionKey: job.PartitionKey,
//		Error:        "the mail server answered 503",
//	})
type RetryOptions struct {
	// ID is the name of the claimed Flow.
	ID string
	// LeaseToken is the token the claim gave. A lease that ran out is refused
	// with "ERR stale flow lease".
	LeaseToken string
	// FencingToken is the number the claim gave together with the lease token.
	FencingToken int64
	// PartitionKey is the partition of the Flow, as the claim reported it. It
	// is needed for a Flow that was created in a named partition.
	PartitionKey string
	// Error is what went wrong. It is stored with the Flow, so that people can
	// read it later.
	Error any
	// Payload is a new payload for the next attempt; nil keeps the old one.
	Payload any
	// RunAtMS is the time of the next attempt, in milliseconds since 1970, for
	// example from a Retry-After header. 0 waits as the policy of the type
	// says.
	RunAtMS int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// ReturnRecord makes the call return the Flow after the change, which costs
	// a second request.
	ReturnRecord bool
	// StateMeta holds facts about the state the Flow goes to, up to 16.
	StateMeta map[string]any
	// AttributesMerge sets these attributes and keeps the others.
	AttributesMerge map[string]any
	// AttributesDelete are the attributes to take away.
	AttributesDelete []string
}

// FailOptions ends one claimed Flow as failed. ID and the two tokens of the
// claim are needed.
//
//	_, err := client.Fail(ctx, ferricstore.FailOptions{
//		ID: job.ID, LeaseToken: job.LeaseToken, FencingToken: job.FencingToken,
//		PartitionKey: job.PartitionKey,
//		Error:        "the upload is not an image",
//	})
type FailOptions struct {
	// ID is the name of the claimed Flow.
	ID string
	// LeaseToken is the token the claim gave. A lease that ran out is refused
	// with "ERR stale flow lease".
	LeaseToken string
	// FencingToken is the number the claim gave together with the lease token.
	FencingToken int64
	// PartitionKey is the partition of the Flow, as the claim reported it. It
	// is needed for a Flow that was created in a named partition.
	PartitionKey string
	// Error is why the work cannot succeed. It is stored with the Flow.
	Error any
	// Payload replaces the payload; nil keeps it.
	Payload any
	// TTLMS keeps the Flow readable for this many milliseconds from now,
	// instead of the time the policy of the type gives.
	TTLMS *int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// ReturnRecord makes the call return the Flow after the change, which costs
	// a second request.
	ReturnRecord bool
	// StateMeta holds facts about the end state, up to 16.
	StateMeta map[string]any
	NamedValues
}

// CancelOptions ends a Flow that nobody wants any more. ID and FencingToken are
// needed, and LeaseToken when a worker holds the Flow; [Client.Get] returns
// both.
//
//	order, err := client.Get(ctx, "order-1042", "tenant-a", nil)
//	if err != nil || order == nil {
//		return err
//	}
//	_, err = client.Cancel(ctx, ferricstore.CancelOptions{
//		ID: order.ID, PartitionKey: order.PartitionKey,
//		FencingToken: order.FencingToken, LeaseToken: order.LeaseToken,
//		Reason: "the customer changed their mind",
//	})
type CancelOptions struct {
	// ID is the name of the Flow.
	ID string
	// FencingToken is the current number of the Flow. It is 0 before the first
	// claim.
	FencingToken int64
	// LeaseToken is needed for a Flow that a worker holds. That worker learns
	// of it when its next call is refused.
	LeaseToken string
	// PartitionKey is the partition of the Flow, as the claim reported it. It
	// is needed for a Flow that was created in a named partition.
	PartitionKey string
	// Reason is why, stored as the error of the Flow.
	Reason any
	// TTLMS keeps the Flow readable for this many milliseconds from now,
	// instead of the time the policy of the type gives.
	TTLMS *int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// ReturnRecord makes the call return the Flow after the change, which costs
	// a second request.
	ReturnRecord bool
	// StateMeta holds facts about the end state, up to 16.
	StateMeta map[string]any
	NamedValues
}

// RewindOptions puts a Flow back to an earlier point of its history. ID and
// ToEvent are needed.
//
//	_, err := client.Rewind(ctx, ferricstore.RewindOptions{
//		ID:          "invoice-7",
//		ToEvent:     "1798149741737-1", // from History
//		ExpectState: "failed",
//		Reason:      "the missing font is installed",
//	})
type RewindOptions struct {
	// ID is the name of the Flow.
	ID string
	// ToEvent is the id of the event to go back to, as [Client.History] lists
	// it.
	ToEvent string
	// Reason is why. It is kept in the history.
	Reason any
	// PartitionKey is the partition of the Flow. It is needed for a Flow that
	// was created in a named partition.
	PartitionKey string
	// ExpectState rewinds only if the Flow is in this state now, such as
	// "failed". Empty does not check.
	ExpectState string
	// RunAtMS is the earliest time a worker gets the Flow again, in
	// milliseconds since 1970. 0 means now.
	RunAtMS int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// ReturnRecord makes the call return the Flow after the change, which costs
	// a second request.
	ReturnRecord bool
}

// CompleteManyOptions finishes a batch of claimed Flows that share one result.
//
//	jobs, err := client.ClaimJobs(ctx, ferricstore.ClaimDueOptions{
//		Type: "email", Worker: "mailer-1", PartitionKey: "tenant-a", Limit: 100,
//	})
//	if err != nil {
//		return err
//	}
//	_, err = client.CompleteMany(ctx, ferricstore.CompleteManyOptions{
//		PartitionKey: "tenant-a",
//		Items:        jobs,
//		Result:       "sent",
//	})
type CompleteManyOptions struct {
	// PartitionKey is the partition all items share, and makes the batch all or
	// nothing. When it is empty, each item needs its own partition, as claims
	// report it.
	PartitionKey string
	// Items are the claimed Flows as [Client.ClaimJobs] returned them, up to
	// 1,000 on FerricStore and 100,000 on ferricstore2. An empty list sends
	// nothing.
	Items []ClaimedItem
	// Result is stored with every Flow of the batch.
	Result any
	// Payload replaces the payload of every Flow; nil keeps them.
	Payload any
	// TTLMS keeps the Flows readable for this many milliseconds from now,
	// instead of the time the policy of the type gives.
	TTLMS *int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// Independent set to true decides each item on its own, so that one stale
	// lease does not stop the others. The call then reports an error without
	// saying which item was refused. [Client.CompleteAndClaim] names them on
	// ferricstore2.
	Independent *bool
	// StateMeta holds facts about the end state, the same for every Flow.
	StateMeta map[string]any
	NamedValues
}

// TransitionManyOptions moves a batch of claimed Flows to another state.
//
//	packed := make([]ferricstore.FencedItem, 0, len(jobs))
//	for _, job := range jobs {
//		packed = append(packed, ferricstore.FencedItem{
//			ID: job.ID, LeaseToken: job.LeaseToken, FencingToken: job.FencingToken,
//			PartitionKey: job.PartitionKey,
//		})
//	}
//	_, err := client.TransitionMany(ctx, ferricstore.TransitionManyOptions{
//		FromState: "running", // claimed Flows are running
//		ToState:   "packed",
//		Items:     packed,
//	})
type TransitionManyOptions struct {
	// PartitionKey is the partition all items share, and makes the batch all or
	// nothing. When it is empty, each item needs its own partition.
	PartitionKey string
	// FromState is the state every Flow must be in now, which is "running" for
	// claimed Flows.
	FromState string
	// ToState is the state they go to. It cannot be "running" or one of the
	// ends.
	ToState string
	// Items are the Flows, each with both tokens of its claim, up to 1,000 on
	// FerricStore and 100,000 on ferricstore2. An empty list sends nothing.
	Items []FencedItem
	// Payload is a new payload for every Flow; nil keeps the old ones.
	Payload any
	// RunAtMS is the earliest time a worker gets the Flows in the new state, in
	// milliseconds since 1970. 0 means now.
	RunAtMS int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// Priority is a new priority, 0 to 2; nil keeps the present ones.
	Priority *int64
	// Independent set to true decides each item on its own, so that one Flow in
	// another state does not stop the others. The call then reports an error
	// without saying which item was refused.
	Independent *bool
	// StateMeta holds facts about the state the Flows go to.
	StateMeta map[string]any
	NamedValues
}

// RetryManyOptions puts a batch of claimed Flows back for another attempt, for
// example because the service they all need is down.
//
//	_, err := client.RetryMany(ctx, ferricstore.RetryManyOptions{
//		PartitionKey: "tenant-a",
//		Items:        jobs,
//		Error:        "the payment service is down",
//		RunAtMS:      now.Add(5 * time.Minute).UnixMilli(),
//	})
type RetryManyOptions struct {
	// PartitionKey is the partition all items share, and makes the batch all or
	// nothing. When it is empty, each item needs its own partition, as claims
	// report it.
	PartitionKey string
	// Items are the claimed Flows as [Client.ClaimJobs] returned them, up to
	// 1,000 on FerricStore and 100,000 on ferricstore2. An empty list sends
	// nothing.
	Items []ClaimedItem
	// Error is what went wrong, stored with every Flow.
	Error any
	// Payload is a new payload for every Flow; nil keeps the old ones.
	Payload any
	// RunAtMS is the time of the next attempt, in milliseconds since 1970. 0
	// waits as the policy of the type says.
	RunAtMS int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// Independent set to true decides each item on its own, so that one stale
	// lease does not stop the others. The call then reports an error without
	// saying which item was refused.
	Independent *bool
	// StateMeta holds facts about the state the Flows go back to.
	StateMeta map[string]any
	// AttributesMerge sets these attributes on every Flow and keeps the others.
	AttributesMerge map[string]any
	// AttributesDelete are the attributes to take away from every Flow.
	AttributesDelete []string
}

// FailManyOptions ends a batch of claimed Flows as failed, with one common
// reason.
//
//	_, err := client.FailMany(ctx, ferricstore.FailManyOptions{
//		PartitionKey: "tenant-a",
//		Items:        jobs,
//		Error:        "the campaign was withdrawn",
//	})
type FailManyOptions struct {
	// PartitionKey is the partition all items share, and makes the batch all or
	// nothing. When it is empty, each item needs its own partition, as claims
	// report it.
	PartitionKey string
	// Items are the claimed Flows as [Client.ClaimJobs] returned them, up to
	// 1,000 on FerricStore and 100,000 on ferricstore2. An empty list sends
	// nothing.
	Items []ClaimedItem
	// Error is why the work cannot succeed, stored with every Flow.
	Error any
	// Payload replaces the payload of every Flow; nil keeps them.
	Payload any
	// TTLMS keeps the Flows readable for this many milliseconds from now,
	// instead of the time the policy of the type gives.
	TTLMS *int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// Independent set to true decides each item on its own, so that one stale
	// lease does not stop the others. The call then reports an error without
	// saying which item was refused.
	Independent *bool
	// StateMeta holds facts about the end state, the same for every Flow.
	StateMeta map[string]any
	NamedValues
}

// CancelManyOptions ends a batch of Flows that nobody wants any more. It works
// on Flows that nobody holds; for one that a worker holds use [Client.Cancel]
// with its lease token.
//
//	_, err := client.CancelMany(ctx, ferricstore.CancelManyOptions{
//		PartitionKey: "tenant-a",
//		Items: []ferricstore.FencedItem{
//			{ID: "promo-1"}, // never claimed, so the fencing token is 0
//			{ID: "promo-2"},
//		},
//		Reason: "the sale is over",
//	})
type CancelManyOptions struct {
	// PartitionKey is the partition all items share, and makes the batch all or
	// nothing. When it is empty, each item needs its own partition.
	PartitionKey string
	// Items are the Flows with their fencing tokens, up to 1,000 on FerricStore
	// and 100,000 on ferricstore2. An empty list sends nothing.
	Items []FencedItem
	// Reason is why, stored as the error of every Flow.
	Reason any
	// TTLMS keeps the Flows readable for this many milliseconds from now,
	// instead of the time the policy of the type gives.
	TTLMS *int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// Independent set to true decides each item on its own, so that one Flow
	// that has ended does not stop the others. The call then reports an error
	// without saying which item was refused.
	Independent *bool
	// StateMeta holds facts about the end state, the same for every Flow.
	StateMeta map[string]any
	NamedValues
}

// SignalOptions tells a Flow that something happened outside, and may move it
// on. ID and Signal are needed.
//
//	_, err := client.Signal(ctx, ferricstore.SignalOptions{
//		ID:             "order-1042",
//		PartitionKey:   "tenant-a", // as it was created
//		Signal:         "paid",
//		IdempotencyKey: "evt_81", // the provider may call twice
//		IfStates:       []string{"awaiting_payment"},
//		TransitionTo:   "paid",
//		NamedValues:    ferricstore.NamedValues{Values: map[string]any{"receipt": "R-556"}},
//	})
type SignalOptions struct {
	// ID is the name of the Flow.
	ID string
	// Signal is the name of what happened, such as "paid". The history shows
	// it.
	Signal string
	// PartitionKey is the partition of the Flow. It is needed for a Flow that
	// was created in a named partition.
	PartitionKey string
	// IdempotencyKey is the id of the event itself. A second signal with the
	// same key changes nothing; with other content it is refused.
	IdempotencyKey string
	// IfStates makes a signal with TransitionTo move the Flow only while it is
	// in one of these states. A signal that moves nothing is not checked.
	IfStates []string
	// TransitionTo moves the Flow to this state; it needs IfStates. Empty
	// leaves the Flow where it is.
	TransitionTo string
	// RunAtMS is the earliest time a worker gets the moved Flow, in
	// milliseconds since 1970. 0 means now.
	RunAtMS int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	NamedValues
}

// ValuePutOptions says to whom a stored value belongs. With no OwnerFlowID and
// Name it is a shared value; with both it is a named value of that Flow.
//
//	_, err := client.ValuePut(ctx, "12 Elm St", ferricstore.ValuePutOptions{
//		OwnerFlowID:  "order-1042",
//		PartitionKey: "tenant-a",
//		Name:         "address",
//		Override:     ferricstore.Bool(true), // replace the old address
//	})
type ValuePutOptions struct {
	// PartitionKey is the partition of the Flows that use the value. Flows of
	// another partition that refer to it are refused with "CROSSSLOT".
	PartitionKey string
	// OwnerFlowID is the Flow the value belongs to. It goes together with Name.
	OwnerFlowID string
	// Name is what the value is called in that Flow, up to 256 bytes.
	Name string
	// Override set to true replaces a value that is there. Otherwise a
	// different value under the same name is refused.
	Override *bool
	// TTLMS removes a shared value after this many milliseconds; nil keeps it.
	// A named value cannot have one: it goes with its Flow.
	TTLMS *int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
}

// ReadOptions says which Flows of a type a list or a count looks at.
// [Client.List], [Client.Terminals], [Client.Failures], [Client.ByParent],
// [Client.ByRoot] and [Client.ByCorrelation] need a PartitionKey.
//
//	hourAgo := now.Add(-time.Hour).UnixMilli()
//	failed, err := client.Failures(ctx, "payment", ferricstore.ReadOptions{
//		PartitionKey: "tenant-a",
//		FromMS:       &hourAgo,
//		Rev:          ferricstore.Bool(true), // the newest first
//		Count:        ferricstore.Int(20),
//	})
type ReadOptions struct {
	// PartitionKey is the partition to look at. Counts such as [Client.Stats]
	// take an empty one for the Flows that were created without a partition;
	// lists refuse it.
	PartitionKey string
	// Count is the most items to return; nil means 100, and lists of Flows
	// allow no more than that.
	Count *int
	// FromMS finds Flows that last changed at this time or later, in
	// milliseconds since 1970.
	FromMS *int64
	// ToMS finds Flows that last changed at this time or earlier.
	ToMS *int64
	// Rev set to true returns the latest changes first.
	Rev *bool
	// State is the state to look at. Empty means "queued" for [Client.List] and
	// the counts, and "any" looks at every state if you also give an attribute.
	State string
	// TerminalOnly set to true makes [Client.List], [Client.ByParent] and its
	// siblings return Flows that have ended.
	TerminalOnly *bool
	// IncludeCold also counts what FerricStore has moved from memory to disk;
	// ferricstore2 ignores it. Lists of Flows refuse it.
	IncludeCold *bool
	// ConsistentProjection makes FerricStore wait until its index has caught up
	// before it counts; ferricstore2 ignores it. Lists of Flows refuse it.
	ConsistentProjection *bool
	// Attributes are facts a Flow must have, such as "region": "eu". The policy
	// of the type must index them for the state "any".
	Attributes map[string]any
}

// HistoryOptions says which events of one Flow [Client.History] reads. Only ID
// is needed.
//
//	events, err := client.History(ctx, ferricstore.HistoryOptions{
//		ID:           "order-1042",
//		PartitionKey: "tenant-a",
//		Event:        "retry",                // only the failed attempts
//		Values:       ferricstore.Bool(true), // with the error of each
//	})
type HistoryOptions struct {
	// ID is the name of the Flow.
	ID string
	// PartitionKey is the partition of the Flow. It is needed for a Flow that
	// was created in a named partition.
	PartitionKey string
	// Count is the most events to return; 0 means 100. They are the newest
	// ones, listed from the oldest on.
	Count int
	// FromEvent is the id of the first event to return.
	FromEvent string
	// ToEvent is the id of the last event to return.
	ToEvent string
	// FromMS returns events of this time or later, in milliseconds since 1970.
	FromMS *int64
	// ToMS returns events of this time or earlier.
	ToMS *int64
	// FromVersion returns events from this version of the Flow on.
	FromVersion *int64
	// ToVersion returns events up to this version of the Flow.
	ToVersion *int64
	// Rev set to true lists the newest event first.
	Rev *bool
	// Event returns only events of this kind, such as "claimed", "retry" or
	// "signaled".
	Event string
	// Worker returns only the events of this worker.
	Worker string
	// IncludeCold also reads events that FerricStore has moved from memory to
	// disk; ferricstore2 always reads all and ignores it.
	IncludeCold *bool
	// ConsistentProjection makes FerricStore wait until its index has caught
	// up; ferricstore2 ignores it.
	ConsistentProjection *bool
	// Values set to true adds the payload, result and error of each event.
	Values *bool
	// PayloadMaxBytes leaves out those values that are larger than this; 65,536
	// is the most and the default.
	PayloadMaxBytes *int64
}

// SpawnChildrenOptions starts children for a Flow and says what the parent does
// when they end. In a workflow handler, [WaitForChildren] fills most of it in.
//
//	_, err := client.SpawnChildren(ctx, ferricstore.SpawnChildrenOptions{
//		ID: job.ID, PartitionKey: job.PartitionKey,
//		LeaseToken: job.LeaseToken, FencingToken: &job.FencingToken,
//		GroupID:   "parcels",
//		FromState: "running",
//		WaitState: "packing", // no worker claims this state
//		Success:   "packed",
//		Failure:   "needs_help",
//		Children: []ferricstore.ChildSpec{
//			{ID: job.ID + ":parcel-1", Type: "parcel", Payload: "3 books"},
//			{ID: job.ID + ":parcel-2", Type: "parcel", Payload: "1 lamp"},
//		},
//	})
type SpawnChildrenOptions struct {
	// ID is the name of the parent.
	ID string
	// Children are the Flows to start: 1 to 1,000 on FerricStore, 1 to 100,000
	// on ferricstore2.
	Children []ChildSpec
	// PartitionKey is the partition of the parent. It is needed; the children
	// go there too.
	PartitionKey string
	// LeaseToken is the token of the claim, when a worker holds the parent.
	LeaseToken string
	// FencingToken is the current number of the parent. It is needed.
	FencingToken *int64
	// GroupID names this group of children, up to 128 bytes; empty means
	// "default". Starting the same group with the same children again changes
	// nothing.
	GroupID string
	// Wait is "all" to wait for every child, "any" to go on after the first
	// that completes, or "none", which moves the parent to Success at once.
	// Empty means "all".
	Wait string
	// WaitState is the state the parent waits in. Choose one that no worker
	// claims. It is needed unless Wait is "none".
	WaitState string
	// Success is the state the parent goes to when the wait is over. It is
	// needed.
	Success string
	// Failure is the state the parent goes to when a child fails and
	// OnChildFailed is not "ignore". It is needed unless Wait is "none".
	Failure string
	// FromState checks the state of the parent first: "running" when a worker
	// holds it. Empty does not check.
	FromState string
	// OnChildFailed is "fail_parent", the default, or "ignore", which counts a
	// failed child as ended.
	OnChildFailed string
	// OnParentClosed says what happens to the children when the parent ends
	// first: "cancel_children", the default, or "abandon_children", which lets
	// them go on.
	OnParentClosed string
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// MaxActiveMS ends each child as failed when it is older than this, in
	// milliseconds. nil uses the policy of its type.
	MaxActiveMS any
	// Values are named values that every child gets.
	Values map[string]any
	// ValueRefs are stored values that every child gets under these names, for
	// one large input that all share.
	ValueRefs map[string]string
}

// RetentionCleanupOptions bounds one run of [Client.RetentionCleanup].
//
//	removed, err := client.RetentionCleanup(ctx, ferricstore.RetentionCleanupOptions{
//		Limit: ferricstore.Int(1_000),
//	})
type RetentionCleanupOptions struct {
	// Limit is the most Flows to work on in this call; nil means 100.
	Limit *int
	// NowMS replaces the clock, for tests. ferricstore2 ignores it and uses its
	// own clock.
	NowMS *int64
}

// Bool returns a pointer to value, for options where nil means "not set".
//
//	opt := ferricstore.CreateOptions{Idempotent: ferricstore.Bool(true)}
func Bool(value bool) *bool { return &value }

// Int64 returns a pointer to value, for options where nil means "not set".
//
//	opt := ferricstore.CreateOptions{Priority: ferricstore.Int64(2)}
func Int64(value int64) *int64 { return &value }

// Int returns a pointer to value, for options where nil means "not set".
//
//	opt := ferricstore.ReadOptions{PartitionKey: "tenant-a", Count: ferricstore.Int(20)}
func Int(value int) *int { return &value }
