package ferricstore

import (
	"context"
	"errors"
)

// ForkOptions configures Client.Fork (FLOW.FORK, FerricStore 0.12.25+): copies of
// Flow ID as it stood at history event ToEvent, in an isolated lane of a fork
// group's arm. The source is not changed.
type ForkOptions struct {
	ID      string
	ToEvent string
	// Group is 1-64 bytes of letters, digits, '.', '_' and '-'; Arm 1-32 bytes.
	Group string
	Arm   string
	// Count of forks, 1-100 (0 means 1). A larger count adds the missing ones.
	Count           int
	PartitionKey    string
	ExpectedVersion *int64
	RunAtMS         int64
	// TTLMS bounds each fork's active life and how long it is kept once
	// terminal (0 means the server default, seven days).
	TTLMS int64
	// Attributes merge over the event's; names starting with "fork." are reserved.
	Attributes map[string]any
	NowMS      int64
}

// ForkResult names the forks FLOW.FORK created (or found, on a retry). Claim
// them with ClaimDueOptions{ForkGroup: Group, ForkArm: Arm}.
type ForkResult struct {
	IDs          []string
	Type         string
	PartitionKey string
	Group        string
	Arm          string
	SourceID     string
	EventID      string
}

// ForkRun is one run of a fork arm.
type ForkRun struct {
	ID          string
	State       string
	Version     int64
	Attempts    int64
	UpdatedAtMS int64
}

// ForkArm summarizes one arm of a fork group.
type ForkArm struct {
	Type   string
	Counts map[string]int64
	Runs   []ForkRun
}

// ForkGroup is FLOW.FORK.GET's summary of a fork group by arm.
type ForkGroup struct {
	Group        string
	PartitionKey string
	Arms         map[string]ForkArm
}

// ForkCancelResult reports what FLOW.FORK.CANCEL closed.
type ForkCancelResult struct {
	Group           string
	Cancelled       []string
	AlreadyTerminal int64
	Failed          [][2]string
}

// Fork copies a Flow as it stood at one of its history events into isolated
// runs of a fork group's arm (FLOW.FORK).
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

// ForkGet summarizes a fork group's runs by arm (FLOW.FORK.GET).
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

// ForkCancel cancels every run of a fork group that is not terminal (FLOW.FORK.CANCEL).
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
