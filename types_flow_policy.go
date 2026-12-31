package ferricstore

// PolicySnapshot is the policy of a type as it is in force, defaults included.
// [Client.SetPolicy] and [Client.PolicyGet] return it. Pass its Generation as
// ExpectedGeneration of [PolicyOptions] to change the policy only if nobody
// else did.
type PolicySnapshot struct {
	// Type is the kind of work the policy is for.
	Type string
	// State is the state that was asked for, or empty for the policy of the
	// whole type.
	State string
	// Generation goes up with every change; 0 means nobody has set a policy.
	Generation int64
	// Version is the version text of the policy, or nil when it has none.
	Version any
	// Mode is how Flows of the asked state are claimed; empty for the whole
	// type.
	Mode FlowStateMode
	// MaxActiveMS is the age in milliseconds at which a Flow is given up; nil
	// means never.
	MaxActiveMS *int64
	// MaxReleases is how often a Flow may be handed back before a release
	// counts as a retry; nil when the server does not report it.
	MaxReleases *int64
	// Retry holds "max_retries", "backoff" and "exhausted_to".
	Retry map[string]any
	// Retention holds "ttl_ms" and "history_max_events": how long ended Flows
	// and how many events are kept.
	Retention map[string]any
	// IndexedAttributes are the attributes that searches and counts can use.
	IndexedAttributes []string
	// IndexedStateMeta is the state fact that searches can use.
	IndexedStateMeta string
	// Archive is the S3 archive class configured for this type's finished
	// Flows, or empty when this type is not archived.
	Archive string
	// Governance holds the limits and rules set for the type; it is empty when
	// there are none.
	Governance map[string]any
	// States holds the policies of single states that differ from the type.
	States map[string]PolicyStateSnapshot
	// Raw is the policy as the server sent it.
	Raw map[string]any
}

// PolicyStateSnapshot is the part of a [PolicySnapshot] that holds for one
// state.
type PolicyStateSnapshot struct {
	// Mode is how Flows of the state are claimed, side by side or in order.
	Mode FlowStateMode
	// MaxActiveMS is the age in milliseconds at which a Flow is given up; nil
	// means never.
	MaxActiveMS *int64
	// Retry holds "max_retries", "backoff" and "exhausted_to" of the state.
	Retry map[string]any
	// Retention holds "ttl_ms" and "history_max_events" of the state.
	Retention map[string]any
	// Governance holds the limits and rules set for the state.
	Governance map[string]any
	// Raw is the policy of the state as the server sent it.
	Raw map[string]any
}
