package ferricstore

import (
	"context"
	"errors"
)

// ForkOptions says which Flow to copy, from which point, and into which
// experiment. ID, ToEvent, Group and Arm are required. See [Client.Fork].
//
//	copies := ferricstore.ForkOptions{
//		ID:      "chat-7",
//		ToEvent: "1798149741771-1", // from Client.History
//		Group:   "tone",
//		Arm:     "short-answers",
//		Count:   3,
//	}
type ForkOptions struct {
	// ID is the Flow to copy. It is not changed.
	ID string
	// ToEvent is the event of its history to start from, as [Client.History]
	// returns it.
	ToEvent string
	// Group is the name of the experiment: 1 to 64 letters, digits, '.', '_'
	// and '-'.
	Group string
	// Arm is the way these copies try, such as "prompt-b": 1 to 32 of the same
	// signs.
	Arm string
	// Count is how many copies to make, 1 to 100; 0 means 1. Asked again with a
	// larger number, the missing ones are added.
	Count int
	// PartitionKey is the partition of the Flow, if it was created with one.
	PartitionKey string
	// ExpectedVersion makes the copies only if the Flow still has this Version.
	// nil does not check.
	ExpectedVersion *int64
	// RunAtMS is the earliest time a worker may claim the copies, in
	// milliseconds since 1970; 0 means now.
	RunAtMS int64
	// TTLMS is how long a copy may live and is kept once it has ended, in
	// milliseconds, up to a year; 0 means seven days.
	TTLMS int64
	// Attributes are added to those of the original, for example the name of
	// the prompt. Names that start with "fork." are reserved.
	Attributes map[string]any
	// NowMS replaces the client's clock, for tests; 0 uses it. ferricstore2
	// ignores it.
	NowMS int64
}

// ForkResult names the copies [Client.Fork] made, or found when it was asked
// before.
type ForkResult struct {
	// IDs are the ids of the copies, such as "chat-7~tone~short-answers~0".
	IDs []string
	// Type is the type of the copies, such as
	// "assistant#fork:tone:short-answers". Ordinary claims do not see it.
	Type string
	// PartitionKey is the partition of the copies. You need it to read or
	// finish one.
	PartitionKey string
	// Group is the name of the experiment.
	Group string
	// Arm is the way these copies try.
	Arm string
	// SourceID is the Flow that was copied.
	SourceID string
	// EventID is the event the copies start from.
	EventID string
}

// ForkRun is one copy of a Flow in an experiment. Read its result with
// [Client.Get] and the PartitionKey of the [ForkGroup].
type ForkRun struct {
	// ID is the id of the copy.
	ID string
	// State is the state it is in, such as "running" or "completed".
	State string
	// Version goes up with each change of the copy.
	Version int64
	// Attempts is how many times it was tried again.
	Attempts int64
	// UpdatedAtMS is when it last changed, in milliseconds since 1970.
	UpdatedAtMS int64
}

// ForkArm is one way of trying within an experiment, with its copies.
type ForkArm struct {
	// Type is the type its copies have.
	Type string
	// Counts is how many copies are in each state, such as {"completed": 2,
	// "running": 1}.
	Counts map[string]int64
	// Runs are the copies themselves.
	Runs []ForkRun
}

// ForkGroup is an experiment with all its arms, as [Client.ForkGet] returns it.
type ForkGroup struct {
	// Group is the name of the experiment.
	Group string
	// PartitionKey is the partition of all its copies.
	PartitionKey string
	// Arms are the ways that were tried, by name. The map is empty when there
	// is no such experiment.
	Arms map[string]ForkArm
}

// ForkCancelResult says what [Client.ForkCancel] stopped.
type ForkCancelResult struct {
	// Group is the name of the experiment.
	Group string
	// Cancelled are the ids of the copies it cancelled.
	Cancelled []string
	// AlreadyTerminal is how many copies had ended before.
	AlreadyTerminal int64
	// Failed are the copies it could not cancel, each as its id and the reason.
	// Call it again for these.
	Failed [][2]string
}

// Fork makes copies of a Flow as it was at an event of its history, and leaves
// the Flow alone. Use it to compare: the same conversation from the same point
// with two prompts, three runs of each.
//
//	events, err := client.History(ctx, ferricstore.HistoryOptions{ID: "chat-7"})
//	if err != nil || len(events) == 0 {
//		return err
//	}
//	created := events[0].([]any)[0].([]byte) // the id of the first event
//	copies, err := client.Fork(ctx, ferricstore.ForkOptions{
//		ID: "chat-7", ToEvent: string(created),
//		Group: "tone", Arm: "short-answers", Count: 3,
//		Attributes: map[string]any{"prompt": "v2"},
//	})
//	if err != nil {
//		return err
//	}
//	// A worker for this arm asks for it by name, with the type of the original.
//	jobs, err := client.ClaimDue(ctx, ferricstore.ClaimDueOptions{
//		Type: "assistant", Worker: "bench-1", Limit: len(copies.IDs),
//		ForkGroup: "tone", ForkArm: "short-answers",
//	})
//
// Asked again it answers the same and makes nothing new. Compare the arms with
// [Client.ForkGet]. To put the Flow itself back, use [Client.Rewind]. It needs
// FerricStore 0.12.25 or newer, or ferricstore2.
func (c *Client) Fork(ctx context.Context, opt ForkOptions) (ForkResult, error) {
	if opt.ID == "" || opt.ToEvent == "" || opt.Group == "" || opt.Arm == "" {
		return ForkResult{}, errors.New("flow fork requires ID, ToEvent, Group and Arm")
	}
	args := []any{"FLOW.FORK", opt.ID, "TO_EVENT", opt.ToEvent, "GROUP", opt.Group, "ARM", opt.Arm}
	if opt.Count > 0 {
		args = append(args, "COUNT", opt.Count)
	}
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	appendInt64Ptr(&args, "EXPECTED_VERSION", opt.ExpectedVersion)
	if opt.RunAtMS > 0 {
		args = append(args, "RUN_AT", opt.RunAtMS)
	}
	if opt.TTLMS > 0 {
		args = append(args, "TTL_MS", opt.TTLMS)
	}
	appendAttributes(&args, opt.Attributes, nil, nil)
	if opt.NowMS > 0 {
		args = append(args, "NOW", opt.NowMS)
	}
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return ForkResult{}, err
	}
	m, err := nativeMap(value)
	if err != nil {
		return ForkResult{}, err
	}
	return ForkResult{
		IDs:          forkStrings(m["ids"]),
		Type:         asString(m["type"]),
		PartitionKey: asString(m["partition_key"]),
		Group:        asString(m["group"]),
		Arm:          asString(m["arm"]),
		SourceID:     asString(m["source_id"]),
		EventID:      asString(m["event_id"]),
	}, nil
}

// ForkGet reads an experiment: each arm with its copies, and how many are in
// which state. A name that does not exist gives a group without arms, not an
// error.
//
//	group, err := client.ForkGet(ctx, "tone")
//	if err != nil {
//		return err
//	}
//	for name, arm := range group.Arms {
//		fmt.Printf("%s: %d of %d done\n", name, arm.Counts["completed"], len(arm.Runs))
//	}
func (c *Client) ForkGet(ctx context.Context, group string) (ForkGroup, error) {
	if group == "" {
		return ForkGroup{}, errors.New("flow fork group must be non-empty")
	}
	value, err := c.typedReply(ctx, "FLOW.FORK.GET", group)
	if err != nil {
		return ForkGroup{}, err
	}
	m, err := nativeMap(value)
	if err != nil {
		return ForkGroup{}, err
	}
	out := ForkGroup{Group: asString(m["group"]), PartitionKey: asString(m["partition_key"]), Arms: map[string]ForkArm{}}
	arms, _ := nativeMap(m["arms"])
	for name, raw := range arms {
		arm, _ := nativeMap(raw)
		summary := ForkArm{Type: asString(arm["type"]), Counts: map[string]int64{}}
		counts, _ := nativeMap(arm["counts"])
		for state, count := range counts {
			summary.Counts[state], _ = responseInt64(count, nil)
		}
		for _, rawRun := range forkList(arm["runs"]) {
			run, _ := nativeMap(rawRun)
			version, _ := responseInt64(run["version"], nil)
			attempts, _ := responseInt64(run["attempts"], nil)
			updated, _ := responseInt64(run["updated_at_ms"], nil)
			summary.Runs = append(summary.Runs, ForkRun{
				ID: asString(run["id"]), State: asString(run["state"]),
				Version: version, Attempts: attempts, UpdatedAtMS: updated,
			})
		}
		out.Arms[name] = summary
	}
	return out, nil
}

// ForkCancel stops every copy of an experiment that has not ended, once you
// know enough. reason is kept in the history of each and may be "".
//
//	stopped, err := client.ForkCancel(ctx, "tone", "short answers win")
//	if err != nil {
//		return err
//	}
//	fmt.Println(len(stopped.Cancelled), "copies cancelled")
func (c *Client) ForkCancel(ctx context.Context, group, reason string) (ForkCancelResult, error) {
	if group == "" {
		return ForkCancelResult{}, errors.New("flow fork group must be non-empty")
	}
	args := []any{"FLOW.FORK.CANCEL", group}
	appendOpt(&args, "REASON", reason)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return ForkCancelResult{}, err
	}
	m, err := nativeMap(value)
	if err != nil {
		return ForkCancelResult{}, err
	}
	terminal, _ := responseInt64(m["already_terminal"], nil)
	out := ForkCancelResult{Group: asString(m["group"]), Cancelled: forkStrings(m["cancelled"]), AlreadyTerminal: terminal}
	for _, raw := range forkList(m["failed"]) {
		pair := forkList(raw)
		if len(pair) == 2 {
			out.Failed = append(out.Failed, [2]string{asString(pair[0]), asString(pair[1])})
		}
	}
	return out, nil
}

func forkList(value any) []any {
	if list, ok := value.([]any); ok {
		return list
	}
	return nil
}

func forkStrings(value any) []string {
	list := forkList(value)
	out := make([]string, 0, len(list))
	for _, item := range list {
		out = append(out, asString(item))
	}
	return out
}
