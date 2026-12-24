package ferricstore

type FlowRecord struct {
	ID           string
	Type         string
	State        string
	PartitionKey string
	Payload      any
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
	Error          any
	FailureReason  string
	MaxActiveMS    int64
	LeaseToken     string
	FencingToken   int64
	Version        int64
	// Releases counts how often the Flow was handed back with no attempt spent.
	Releases         int64
	ParentFlowID     string
	RootFlowID       string
	CorrelationID    string
	RunState         string
	Attributes       map[string]any
	StateMeta        map[string]any
	IndexedStateMeta string
	Values           map[string]any
	ValueRefs        map[string]any
	ValueSizes       map[string]any
	ValueOmitted     map[string]any
	ValueMissing     map[string]any
	Raw              map[string]any
}

type CreateItem struct {
	ID           string
	Payload      any
	PartitionKey string
	Values       map[string]any
	ValueRefs    map[string]string
	Attributes   map[string]any
	StateMeta    map[string]any
	MaxActiveMS  any
}

type ChildSpec struct {
	ID           string
	Type         string
	Payload      any
	PartitionKey string
	Values       map[string]any
	ValueRefs    map[string]string
	Attributes   map[string]any
	StateMeta    map[string]any
	MaxActiveMS  any
}

type ClaimedItem struct {
	ID           string
	LeaseToken   string
	FencingToken int64
	PartitionKey string
	Type         string
	State        string
	RunState     string
	Payload      any
	Attributes   map[string]any
}

type FencedItem struct {
	ID           string
	FencingToken int64
	LeaseToken   string
	PartitionKey string
}

type RetryPolicy struct {
	MaxRetries int
	// MaxRetriesSet sends MaxRetries even when it is zero.
	MaxRetriesSet bool
	Backoff       string
	BaseMS        int64
	// BaseMSSet sends BaseMS even when it is zero.
	BaseMSSet bool
	MaxMS     int64
	// MaxMSSet sends MaxMS even when it is zero.
	MaxMSSet  bool
	JitterPct int
	// JitterPctSet sends JitterPct even when it is zero.
	JitterPctSet bool
	ExhaustedTo  string
}

// FlowStateMode controls how FerricStore claims due work within one Flow state.
type FlowStateMode string

const (
	// FlowStateModeParallel keeps the default parallel claim behavior for a state.
	FlowStateModeParallel FlowStateMode = "PARALLEL"
	// FlowStateModeFIFO opts a state into per-partition FIFO claiming.
	FlowStateModeFIFO FlowStateMode = "FIFO"
)

// FlowStatePolicy configures state-scoped Flow policy such as FIFO mode and retry overrides.
type FlowStatePolicy struct {
	Mode  FlowStateMode
	Retry *RetryPolicy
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

type CreateOptions struct {
	ID             string
	Type           string
	State          string
	Payload        any
	PartitionKey   string
	ParentFlowID   string
	RootFlowID     string
	CorrelationID  string
	RunAtMS        int64
	NowMS          int64
	Priority       *int64
	Idempotent     *bool
	RetentionTTLMS *int64
	MaxActiveMS    any
	Values         map[string]any
	ValueRefs      map[string]string
	Attributes     map[string]any
	StateMeta      map[string]any
	ReturnRecord   bool
}

type CreateManyOptions struct {
	PartitionKey   string
	Items          []CreateItem
	Type           string
	State          string
	RunAtMS        int64
	NowMS          int64
	Priority       *int64
	Idempotent     *bool
	Independent    *bool
	RetentionTTLMS *int64
	MaxActiveMS    any
	Values         map[string]any
	ValueRefs      map[string]string
	Attributes     map[string]any
	StateMeta      map[string]any
}

type ClaimDueOptions struct {
	Type              string
	State             string
	States            []string
	Worker            string
	PartitionKey      string
	PartitionKeys     []string
	LeaseMS           int64
	Limit             int
	Priority          *int64
	NowMS             int64
	BlockMS           *int64
	ReclaimExpired    *bool
	ReclaimRatio      *int64
	JobOnly           bool
	Payload           *bool
	PayloadMaxBytes   *int64
	Values            []string
	IncludeState      bool
	IncludeAttributes *bool
	// ForkGroup and ForkArm claim one arm of a fork group (FerricStore
	// 0.12.25+); set both, and no partition.
	ForkGroup string
	ForkArm   string
	// PreferPartitions are the partitions to take Flows from first, best
	// first; the others follow once those have none due (ferricstore2 0.2.12
	// or newer). At most 16, each one the claim takes from.
	PreferPartitions []string
	// PreferWindowMS bounds the preference: no Flow is passed over for a
	// preferred one that fell due this many milliseconds or more after it. 0
	// means the server's default of 60,000.
	PreferWindowMS int64
}

type ReclaimOptions struct {
	Type              string
	State             string
	Worker            string
	PartitionKey      string
	PartitionKeys     []string
	LeaseMS           int64
	Limit             int
	Priority          *int64
	NowMS             int64
	JobOnly           bool
	Payload           *bool
	PayloadMaxBytes   *int64
	Values            []string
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

type NamedValues struct {
	Values           map[string]any
	ValueRefs        map[string]string
	DropValues       []string
	OverrideValues   []string
	AttributesMerge  map[string]any
	AttributesDelete []string
}
