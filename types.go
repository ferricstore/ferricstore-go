package ferricstore

// FlowRecord is one Flow as the server stores it: what it is, where it stands
// and who holds it. [Client.Get], [Client.ClaimDue] and the queries of
// [Client.List] return it, and handlers of a [QueueWorker] receive it.
//
// Which fields are filled depends on the read. A claim brings the payload;
// [Client.Get] brings only its reference. Fields without a Go name, such as the
// number of attempts, are in Raw.
//
//	record, err := client.Get(ctx, "order-1042", "tenant-a", nil)
//	if err != nil {
//		return err
//	}
//	if record == nil {
//		return errors.New("there is no such order")
//	}
//	fmt.Println(record.State, record.Raw["attempts"])
type FlowRecord struct {
	// ID is the name the Flow was created with, such as "order-1042".
	ID string
	// Type is the kind of work; workers claim by it.
	Type string
	// State is where the Flow is now: "running" while a worker holds it, and
	// "completed", "failed" or "cancelled" once it has ended.
	State string
	// PartitionKey is the group the Flow belongs to. One that starts with
	// "__flow_auto__:" was chosen from the id, because the Flow was created
	// without a partition. Pass it back with every change.
	PartitionKey string
	// Payload is the input of the work, decoded by the client's [Codec]. It is
	// nil when the read did not ask for it.
	Payload any
	// PayloadRef names where the payload is, for ValueMGet. Reads report it
	// beside a payload too large to return inline.
	PayloadRef string
	// PayloadSize is the payload's size in bytes, when the read reported it.
	PayloadSize int64
	// PayloadOmitted is true when the payload exceeded the read's inline limit
	// (64 KiB, or its PayloadMaxBytes) and the record carries PayloadRef
	// instead. Claims and StartAndClaim fill such payloads themselves unless
	// the caller set PayloadMaxBytes.
	PayloadOmitted bool
	// Result is what the worker stored when it completed the Flow, decoded by
	// the client's [Codec]. [Client.GetWithPayload] brings it; other reads leave
	// it nil.
	Result any
	// Error is what the last failed attempt stored, decoded by the client's
	// [Codec]. The errors of this package's workers arrive as a map with
	// "message" and "type".
	Error any
	// FailureReason is the "reason" of a stored error that has one, such as
	// "max_active_ms" when the server ended the Flow for its age.
	FailureReason string
	// MaxActiveMS is how long after its creation the server gives up on the
	// Flow, in milliseconds. 0 means the Flow has no such limit of its own.
	MaxActiveMS int64
	// LeaseToken names the claim that holds the Flow. Give it back to complete,
	// retry, move or release the Flow. It is empty when nobody holds it.
	LeaseToken string
	// FencingToken goes up with every claim. Give it back together with
	// LeaseToken; pass it to other systems you write to, so that they can
	// refuse a worker that is behind.
	FencingToken int64
	// Version goes up by one with every change of the Flow.
	Version int64
	// Releases counts how often the Flow was handed back with no attempt spent.
	Releases int64
	// ParentFlowID is the Flow that spawned this one, or that was named as its
	// parent at creation.
	ParentFlowID string
	// RootFlowID is the Flow at the top of the family; a Flow without a parent
	// is its own root.
	RootFlowID string
	// CorrelationID is your own id for the request or trace the Flow belongs
	// to.
	CorrelationID string
	// RunState is the state the Flow was claimed from, while State says
	// "running".
	RunState string
	// Attributes are the facts to search by, such as a region. Texts in it are
	// []byte.
	Attributes map[string]any
	// StateMeta holds the facts written for each state, keyed by the name of
	// the state. Texts in it are []byte.
	StateMeta map[string]any
	// IndexedStateMeta is the state fact that the policy of the type makes
	// searchable, when the read reports it.
	IndexedStateMeta string
	// Values are the named values this read asked for, decoded by the client's
	// [Codec].
	Values map[string]any
	// ValueRefs says where every named value is stored: for each name a map
	// with its "ref", "version" and "digest". Pass the ref to
	// [Client.ValueMGet].
	ValueRefs map[string]any
	// ValueSizes are the sizes in bytes of the named values the read asked for.
	ValueSizes map[string]any
	// ValueOmitted names the values that were too large to come with the
	// record; read them with [Client.ValueMGet].
	ValueOmitted map[string]any
	// ValueMissing names the values the read asked for and the Flow does not
	// have.
	ValueMissing map[string]any
	// Raw is the whole record as the server sent it, with "attempts",
	// "lease_owner", "result_ref", "next_run_at_ms" and all other fields. Texts
	// in it are []byte.
	Raw map[string]any
}

// CreateItem is one Flow of a [Client.CreateMany] batch. Its fields win over
// the shared ones of [CreateManyOptions].
type CreateItem struct {
	// ID is the name of the Flow. A name taken from the work, such as
	// "invoice-7", makes a second create refuse instead of doing the work
	// twice.
	ID string
	// Payload is the input of this Flow, encoded by the client's [Codec].
	Payload any
	// PartitionKey is the group of this Flow. Set it in all items or in none,
	// and only when the batch itself names no partition.
	PartitionKey string
	// Values are named values for this Flow, beside the payload.
	Values map[string]any
	// ValueRefs are named values that are already stored, as name and
	// reference.
	ValueRefs map[string]string
	// Attributes are facts to search this Flow by, such as "region".
	Attributes map[string]any
	// StateMeta holds facts about the first state of this Flow.
	StateMeta map[string]any
	// MaxActiveMS ends this Flow as failed when it is older than this, in
	// milliseconds, or never with [FlowMaxActiveInfinity].
	MaxActiveMS any
}

// ChildSpec is one child Flow for [Client.SpawnChildren] or
// [WaitForChildren].
type ChildSpec struct {
	// ID is the name of the child, such as "order-1042:invoice".
	ID string
	// Type is the kind of work of the child, which its own workers claim by.
	Type string
	// State is the state the child starts in; empty means "queued". Name the
	// first state of its [Workflow] when that is another one.
	State string
	// Payload is the input of the child, encoded by the client's [Codec].
	Payload any
	// PartitionKey is the partition of the child; empty means that of the
	// parent. Another one is usually refused with "CROSSSLOT", because the
	// server keeps a family in one place.
	PartitionKey string
	// Values are named values for the child, beside its payload.
	Values map[string]any
	// ValueRefs are named values that are already stored, so that many children
	// can share a large one.
	ValueRefs map[string]string
	// Attributes are facts to search the child by, such as "region".
	Attributes map[string]any
	// StateMeta holds facts about the first state of the child.
	StateMeta map[string]any
	// MaxActiveMS ends the child as failed when it is older than this, in
	// milliseconds, or never with [FlowMaxActiveInfinity].
	MaxActiveMS any
}

// ClaimedItem is a claimed Flow in its short form: its id and the two tokens
// that prove the claim. [Client.ClaimJobs] returns it, and
// [Client.CompleteMany] and its siblings take it.
type ClaimedItem struct {
	// ID is the name of the claimed Flow.
	ID string
	// LeaseToken names the claim. Give it back with every change of the Flow.
	LeaseToken string
	// FencingToken is the number of the claim, which goes up each time. Give it
	// back with every change.
	FencingToken int64
	// PartitionKey is the group the Flow is in, also when the server chose it.
	// Give it back with every change.
	PartitionKey string
	// Type is empty after [Client.ClaimJobs]: the claim asked for one type, so
	// the server does not repeat it.
	Type string
	// State is "running": the Flow is held by the claim.
	State string
	// RunState is the state the Flow was claimed from. It is filled only when
	// the claim set IncludeState.
	RunState string
	// Payload is nil after [Client.ClaimJobs], and batches such as
	// [Client.CompleteMany] ignore it. Use [Client.ClaimDue] to get payloads.
	Payload any
	// Attributes are the facts of the Flow, unless the claim set
	// IncludeAttributes to false.
	Attributes map[string]any
}

// FencedItem names one Flow of [Client.TransitionMany] or [Client.CancelMany].
type FencedItem struct {
	// ID is the name of the Flow.
	ID string
	// FencingToken is the current number from a claim or from [Client.Get]. It
	// is 0 before the first claim.
	FencingToken int64
	// LeaseToken is the token of the claim. [Client.TransitionMany] needs it for
	// Flows that a worker holds; leave it empty for Flows that wait.
	// [Client.CancelMany] does not use it.
	LeaseToken string
	// PartitionKey is the group of the Flow. Leave it empty when the batch
	// names one partition for all.
	PartitionKey string
}

// RetryPolicy says how often a Flow is tried again and how long it waits
// between the tries. Put it into the [PolicyOptions] of a type, or into the
// [FlowStatePolicy] of one state. Fields left at zero keep the server's values:
// 3 retries, waiting 1 second and then twice as long each time, up to 30
// seconds.
//
//	_, err := queue.InstallPolicy(ctx, ferricstore.PolicyOptions{
//		Retry: &ferricstore.RetryPolicy{
//			MaxRetries: 8,
//			Backoff:    "exponential",
//			BaseMS:     2_000,
//			MaxMS:      10 * 60 * 1000,
//			JitterPct:  20, // so that a thousand e-mails do not retry in the same second
//		},
//	})
type RetryPolicy struct {
	// MaxRetries is how often the work is tried again after the first failure,
	// 0 to 1,000.
	MaxRetries int
	// MaxRetriesSet sends MaxRetries even when it is zero.
	MaxRetriesSet bool
	// Backoff is how the wait grows: "none", "fixed", "linear" or
	// "exponential".
	Backoff string
	// BaseMS is the first wait in milliseconds, at most 30 days.
	BaseMS int64
	// BaseMSSet sends BaseMS even when it is zero.
	BaseMSSet bool
	// MaxMS is the longest wait in milliseconds, at most 30 days.
	MaxMS int64
	// MaxMSSet sends MaxMS even when it is zero.
	MaxMSSet bool
	// JitterPct spreads the waits by up to this many percent, 0 to 100, so that
	// Flows that failed together do not come back together.
	JitterPct int
	// JitterPctSet sends JitterPct even when it is zero.
	JitterPctSet bool
	// ExhaustedTo is the state for a Flow that has used up its retries. Empty
	// means "failed"; a state of your own, such as "manual_review", keeps it
	// workable.
	ExhaustedTo string
}

// FlowStateMode says whether the Flows of a state are worked on side by side or
// one after the other. Set it in a [FlowStatePolicy].
type FlowStateMode string

const (
	// FlowStateModeParallel lets workers take any number of Flows of the state at
	// once. It is what a state does unless you say otherwise.
	FlowStateModeParallel FlowStateMode = "PARALLEL"
	// FlowStateModeFIFO hands out the Flows of the state in the order they came,
	// one at a time within a partition: the messages of one conversation. The
	// Flows need a PartitionKey and take no Priority.
	FlowStateModeFIFO FlowStateMode = "FIFO"
)

// FlowStatePolicy holds the rules of one state, for what the policy of the whole
// type does not fit: messages of one conversation in order, or more patience
// with a slow carrier. Give it to [Workflow.State] or to StatePolicies of
// [PolicyOptions].
//
//	answer := func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
//		return ferricstore.CompleteWith("hello"), nil
//	}
//	workflow.State("answer", answer, ferricstore.FlowStatePolicy{
//		Mode:  ferricstore.FlowStateModeFIFO,
//		Retry: &ferricstore.RetryPolicy{MaxRetries: 20, Backoff: "fixed", BaseMS: 60_000},
//	})
//
// No more than five videos encode at once, over all workers and machines:
//
//	_, err := client.SetPolicy(ctx, "video", ferricstore.PolicyOptions{
//		StatePolicies: map[string]ferricstore.FlowStatePolicy{"encode": {MaxRunning: 5}},
//	})
type FlowStatePolicy struct {
	// Mode says whether Flows of this state run side by side or one after the
	// other; empty keeps what the policy has.
	Mode FlowStateMode
	// Retry replaces the retry policy of the type for this state; nil keeps
	// that of the type.
	Retry *RetryPolicy
	// MaxRunning is how many Flows of this state may run at once, over all
	// workers and machines; 0 keeps what the policy has. A claim that would go
	// over it is refused with a [GovernanceError]. The workers of this package
	// then take fewer, or wait.
	MaxRunning int64
	// RetentionTTLMS is how long a Flow that ended in this state stays
	// readable, in milliseconds; 0 keeps what the policy has.
	RetentionTTLMS int64
	// HistoryMaxEvents is how many events of its history a Flow keeps in this
	// state; 0 keeps what the policy has.
	HistoryMaxEvents int64
}

// RequestContext tells a server or gateway for whom a command runs, for its
// rules and its audit log. It does not sign anybody in, and it gives no rights.
// Pass it to [Client.CommandExecWithContext] or to the options that have such a
// field.
type RequestContext struct {
	// Subject is who asked, such as "user:42".
	Subject string
	// Tenant is the customer or team the request belongs to.
	Tenant string
	// Scopes are the rights the caller claims, such as "orders:write".
	Scopes []string
}

// RateLimitResult is the answer of [Client.RateLimitAdd].
type RateLimitResult struct {
	// Status is "allowed" or "denied"; [RateLimitResult.Allowed] is easier to
	// read.
	Status string
	// Count is the number of events in the window now. Denied events are not in
	// it.
	Count int64
	// Remaining is how many more events fit in the window.
	Remaining int64
	// ResetMS is how long until the window has room again, in milliseconds.
	ResetMS int64
}

// Allowed says whether the event may go ahead.
func (r RateLimitResult) Allowed() bool {
	return r.Status == "allowed"
}

// KeyInfo tells how one key is stored; see [Client.KeyInfo].
type KeyInfo struct {
	// Type is "string", "hash", "list" and so on, or "none" for a missing key.
	Type string
	// ValueSize is the size of the stored value in bytes.
	ValueSize int64
	// TTLMS is the time to live in milliseconds: -1 for none, -2 for a missing
	// key.
	TTLMS int64
	// HotCacheStatus is "hot" when the value is in memory, and "cold" when a
	// read goes to disk.
	HotCacheStatus string
	// LastWriteShard is the number of the shard that stores the key.
	LastWriteShard int64
	// Raw is the reply as the server sent it.
	Raw map[string]any
}

// FetchOrComputeResult is the answer of [Client.FetchOrCompute]: the value, or
// the order to compute it.
type FetchOrComputeResult struct {
	// Status is "hit" when Value holds the cached value, and "compute" when
	// this caller has to produce it.
	Status string
	// Value is the cached value for the status "hit".
	Value any
	// Hint is the text given to [Client.FetchOrCompute], for the status
	// "compute".
	Hint string
	// OwnershipToken proves that this caller has to compute the value. Pass it
	// to [Client.FetchOrComputeResult] or [Client.FetchOrComputeError].
	OwnershipToken any
}

// CreateOptions says what a new Flow is and when it may run. Only ID and Type
// are needed; a [Queue] and a [Workflow] fill those in.
//
//	priority := int64(2)
//	_, err := client.Create(ctx, ferricstore.CreateOptions{
//		ID:           "reminder-1042",
//		Type:         "email",
//		PartitionKey: "tenant-a",
//		Payload:      "Your parcel arrives tomorrow",
//		RunAtMS:      now.Add(24 * time.Hour).UnixMilli(), // not before tomorrow
//		Priority:     &priority,
//		Idempotent:   ferricstore.Bool(true), // sending this request twice is safe
//		Attributes:   map[string]any{"region": "eu"},
//	})
type CreateOptions struct {
	// ID is the name of the Flow, up to 256 bytes. Take it from the work, such
	// as "order-1042": a second create is then refused instead of doing the
	// work twice.
	ID string
	// Type is the kind of work, up to 128 bytes. Workers claim by it.
	Type string
	// State is the state the Flow starts in; empty means "queued". It cannot be
	// "running", which only a claim gives.
	State string
	// Payload is the input of the work, encoded by the client's [Codec].
	Payload any
	// PartitionKey groups Flows, for example by tenant. Pass it again with
	// every later call for this Flow. When it is empty the server chooses one
	// from the id.
	PartitionKey string
	// ParentFlowID notes which Flow this one came from. It only makes the
	// family searchable; for children whose results a parent waits for, use
	// [Client.SpawnChildren].
	ParentFlowID string
	// RootFlowID notes the Flow at the top of the family; empty means the Flow
	// itself.
	RootFlowID string
	// CorrelationID is your own id of the request or trace, up to 256 bytes;
	// find its Flows with [Client.ByCorrelation].
	CorrelationID string
	// RunAtMS is the earliest time a worker gets the Flow, in milliseconds
	// since 1970. 0 means now.
	RunAtMS int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// Priority is 0, 1 or 2; due Flows with a higher one are claimed first. nil
	// means 0.
	Priority *int64
	// Idempotent set to true makes a repeated create with the same content
	// succeed. Other content under the same id is still refused.
	Idempotent *bool
	// RetentionTTLMS is how long the Flow stays readable after it ended, in
	// milliseconds. nil takes it from the policy of the type, which is 7 days
	// if nobody set it.
	RetentionTTLMS *int64
	// MaxActiveMS gives up on the Flow this many milliseconds after its
	// creation, up to a year: it takes no more changes and ends as failed. nil
	// uses the policy of the type, and [FlowMaxActiveInfinity] switches the
	// limit off.
	MaxActiveMS any
	// Values are named values stored beside the payload, for parts that not
	// every step needs to read.
	Values map[string]any
	// ValueRefs are named values that are already stored with
	// [Client.ValuePut], as name and reference.
	ValueRefs map[string]string
	// Attributes are facts to search by, such as "region". Up to 16; a value is a
	// text, a number, a boolean, or a list of up to 16 texts.
	Attributes map[string]any
	// StateMeta holds facts about the first state, up to 16.
	StateMeta map[string]any
	// ReturnRecord makes the call return the new Flow. It costs a second
	// request, so leave it off when the id is all you need.
	ReturnRecord bool
}

// CreateManyOptions describes a batch of Flows for [Client.CreateMany]: the
// items, and what they have in common.
//
//	_, err := client.CreateMany(ctx, ferricstore.CreateManyOptions{
//		Type:         "email",
//		PartitionKey: "tenant-a", // one partition: all are created, or none
//		Items: []ferricstore.CreateItem{
//			{ID: "welcome-7", Payload: "Welcome, Ann"},
//			{ID: "welcome-8", Payload: "Welcome, Bob"},
//		},
//	})
type CreateManyOptions struct {
	// PartitionKey is the partition of all items. When it is empty, each item
	// names its own, or none does and the server chooses.
	PartitionKey string
	// Items are the Flows to create, up to 1,000 on FerricStore and 100,000 on
	// ferricstore2. An empty list sends nothing.
	Items []CreateItem
	// Type is the kind of work of all items.
	Type string
	// State is the state all items start in; empty means "queued".
	State string
	// RunAtMS is the earliest time a worker gets the Flows, in milliseconds
	// since 1970. 0 means now.
	RunAtMS int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// Priority is 0, 1 or 2 for all items; nil means 0.
	Priority *int64
	// Idempotent set to true accepts items that exist already with the same
	// content, so that the batch can be sent again.
	Idempotent *bool
	// Independent set to true creates each item on its own: an id that is taken
	// does not stop the others. The call then reports an error without saying
	// which item was refused, so read the Flows back with [Client.Get] if that
	// matters.
	Independent *bool
	// RetentionTTLMS is how long the Flows stay readable after they ended, in
	// milliseconds. nil takes it from the policy of the type.
	RetentionTTLMS *int64
	// MaxActiveMS gives up on a Flow this many milliseconds after its creation.
	// nil uses the policy of the type, and [FlowMaxActiveInfinity] switches the
	// limit off.
	MaxActiveMS any
	// Values are named values that every item gets.
	Values map[string]any
	// ValueRefs are stored values that every item gets under these names.
	ValueRefs map[string]string
	// Attributes are facts to search by that every item gets, such as the name
	// of the import.
	Attributes map[string]any
	// StateMeta holds facts about the first state, the same for every item.
	StateMeta map[string]any
}

// ClaimDueOptions says which due Flows a worker wants and how long it will hold
// them. Type and Worker are needed.
//
//	wait := int64(5_000)
//	jobs, err := client.ClaimDue(ctx, ferricstore.ClaimDueOptions{
//		Type:         "video",
//		Worker:       "encoder-3",
//		PartitionKey: "ANY",       // Flows of every partition
//		LeaseMS:      10 * 60_000, // longer than one video takes
//		Limit:        4,
//		BlockMS:      &wait, // wait at the server for work instead of asking again
//	})
type ClaimDueOptions struct {
	// Type is the kind of work to claim.
	Type string
	// State limits the claim to Flows that wait in one state; empty takes every
	// state. Flows whose lease ran out come from any state all the same: look at
	// RunState before you work on one, or set ReclaimExpired to false.
	State string
	// States limits the claim to several states. Use it or State.
	States []string
	// Worker is the name of this worker, up to 256 bytes. The Flow shows it as
	// "lease_owner" while it is held.
	Worker string
	// PartitionKey limits the claim to one partition; "ANY" takes from all.
	// When it is empty the claim gets only Flows that were created without a
	// partition.
	PartitionKey string
	// PartitionKeys limits the claim to several partitions. Use it or
	// PartitionKey.
	PartitionKeys []string
	// LeaseMS is how long the worker holds the Flows, in milliseconds; 0 means
	// 30,000. After that another worker gets them, so make it longer than the
	// work, or call [Client.ExtendLease].
	LeaseMS int64
	// Limit is the most Flows to claim, up to 1,000 on FerricStore and 10,000 on
	// ferricstore2; 0 means 1. Do not take more than fits into one lease.
	Limit int
	// Priority limits the claim to Flows of this priority; nil takes all, the
	// highest first.
	Priority *int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// BlockMS makes the server wait this many milliseconds for work when
	// nothing is due. nil answers at once. With 0 it waits without an end: the
	// client disables its default timeout so only ctx ends the wait, and uses a
	// dedicated waiting lane on a native connection.
	BlockMS *int64
	// ReclaimExpired says whether to take Flows whose lease ran out, such as
	// those of a crashed worker. nil means true.
	ReclaimExpired *bool
	// ReclaimRatio is the share of Limit, in percent, that goes to such Flows
	// first; nil means 25.
	ReclaimRatio *int64
	// JobOnly is set by [Client.ClaimJobs] itself; leave it false.
	JobOnly bool
	// Payload set to false leaves the payloads out. nil and true fetch them,
	// however large they are.
	Payload *bool
	// PayloadMaxBytes leaves out payloads larger than this; the record then has
	// PayloadRef and PayloadOmitted.
	PayloadMaxBytes *int64
	// Values are the names of the named values to fetch with each Flow.
	Values []string
	// IncludeState makes [Client.ClaimJobs] fill RunState.
	IncludeState bool
	// IncludeAttributes set to false makes [Client.ClaimJobs] leave the
	// attributes out, which saves bytes.
	IncludeAttributes *bool
	// ForkGroup and ForkArm claim one arm of a fork group; set both, and no
	// partition.
	ForkGroup string
	// ForkArm is the arm within ForkGroup, such as "prompt-b". Set both or
	// neither.
	ForkArm string
	// PreferPartitions are the partitions to take Flows from first, best
	// first; the others follow once those have none due (ferricstore2 0.2.12
	// or newer). At most 16, each one the claim takes from.
	PreferPartitions []string
	// PreferStates are the states to take Flows from first, best first; the
	// others follow once those have none due (ferricstore2 0.2.18 or newer).
	// Up to 16 unique non-empty states, excluding "running" and "any"; when
	// State or States is set every preferred state must belong to it, and
	// max(1, len(PreferPartitions)) * max(1, len(PreferStates)) must be at
	// most 64. With both lists, the partition decides first and the state
	// second.
	PreferStates []string
	// PreferWindowMS bounds PreferPartitions and PreferStates: no Flow is
	// passed over for a preferred one that fell due this many milliseconds or
	// more after it. 0 means the server's default of 60,000.
	PreferWindowMS int64
}

// ReclaimOptions says which abandoned Flows [Client.Reclaim] takes over. Type
// and Worker are needed.
//
//	abandoned, err := client.Reclaim(ctx, ferricstore.ReclaimOptions{
//		Type:         "video",
//		Worker:       "janitor",
//		PartitionKey: "ANY",
//		Limit:        20,
//	})
type ReclaimOptions struct {
	// Type is the kind of work to take over.
	Type string
	// State may be left empty or be "running", as only a held Flow can have a
	// lease that ran out.
	State string
	// Worker is the name of the worker that takes the Flows over.
	Worker string
	// PartitionKey limits the call to one partition; "ANY" takes from all. When
	// it is empty only Flows that were created without a partition are taken.
	PartitionKey string
	// PartitionKeys limits the call to several partitions. Use it or
	// PartitionKey.
	PartitionKeys []string
	// LeaseMS is how long the new worker holds the Flows, in milliseconds; 0
	// means 30,000.
	LeaseMS int64
	// Limit is the most Flows to take over; 0 means 1.
	Limit int
	// Priority limits the call to Flows of this priority; nil takes all.
	Priority *int64
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS int64
	// JobOnly is set by [Client.ReclaimJobs] itself; leave it false.
	JobOnly bool
	// Payload set to false leaves the payloads out. nil and true fetch them,
	// however large they are.
	Payload *bool
	// PayloadMaxBytes leaves out payloads larger than this; the record then has
	// PayloadRef and PayloadOmitted.
	PayloadMaxBytes *int64
	// Values are the names of the named values to fetch with each Flow.
	Values []string
	// IncludeAttributes set to false makes [Client.ReclaimJobs] leave the
	// attributes out.
	IncludeAttributes *bool
	// PreferPartitions are the partitions to take Flows from first, best
	// first; the others follow once those have none due (ferricstore2 0.2.12
	// or newer). At most 16, each one the claim takes from.
	PreferPartitions []string
	// PreferWindowMS bounds the preference: no Flow is passed over for a
	// preferred one that fell due this many milliseconds or more after it. 0
	// means the server's default of 60,000.
	PreferWindowMS int64
}

// NamedValues changes what is stored beside the payload, in the same write as a
// transition, a completion or a signal. A step can so record what it found and
// move on together. The options of those calls embed it.
//
//	_, err := client.Transition(ctx, ferricstore.TransitionOptions{
//		ID: job.ID, FromState: "running", ToState: "packed",
//		LeaseToken: job.LeaseToken, FencingToken: job.FencingToken, PartitionKey: job.PartitionKey,
//		NamedValues: ferricstore.NamedValues{
//			Values:          map[string]any{"label": "box 12"},
//			AttributesMerge: map[string]any{"warehouse": "north"},
//			DropValues:      []string{"draft"},
//		},
//	})
type NamedValues struct {
	// Values are the named values to add. A name that is set already is refused
	// unless it is in OverrideValues.
	Values map[string]any
	// ValueRefs are the named values to add by reference, for data that is
	// stored already.
	ValueRefs map[string]string
	// DropValues are the names to take away from the Flow.
	DropValues []string
	// OverrideValues are the names in Values that may replace a value.
	OverrideValues []string
	// AttributesMerge sets these attributes and keeps the others.
	AttributesMerge map[string]any
	// AttributesDelete are the attributes to take away.
	AttributesDelete []string
}
