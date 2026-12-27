package ferricstore

import (
	"context"
	"fmt"
)

// ScheduleOptions says when a schedule makes a Flow, and which. Target is
// required, and one of Cron, EveryMS, DelayMS or AtMS. See
// [Client.ScheduleCreate].
//
//	report := ferricstore.ScheduleOptions{
//		Cron:     "0 9 * * MON-FRI", // nine o'clock on weekdays
//		Timezone: "Europe/Rome",
//		Target:   map[string]any{"type": "report", "payload": "sales"},
//	}
type ScheduleOptions struct {
	// Target is the Flow to make each time. "type" is required. "state" is its
	// first state ("queued" when left out). "id_prefix" starts the ids of the
	// Flows, which are "<prefix>:<time>:<count>"; without it the id of the
	// schedule is used. "id" gives the exact id, only for a schedule that runs
	// once. "partition_key", "priority" (0 to 2), "payload", "payload_ref",
	// "values", "value_refs", "correlation_id", "parent_flow_id",
	// "root_flow_id" and "run_at_ms" work as in [CreateOptions]. Other names
	// are refused.
	Target map[string]any
	// Kind is "cron", "interval", "delay" or "one_shot". Leave it empty: it
	// follows from the field you set.
	Kind string
	// AtMS runs once at this time, in milliseconds since 1970.
	AtMS *int64
	// DelayMS runs once, this many milliseconds from now.
	DelayMS *int64
	// StartAtMS is when a repeating schedule begins, in milliseconds since
	// 1970; nil means now.
	StartAtMS *int64
	// EveryMS runs again and again with this many milliseconds between.
	EveryMS *int64
	// Cron has five fields: minute, hour, day of month, month, day of week.
	// "*/15 * * * *" is every quarter of an hour.
	Cron string
	// Timezone is the zone the hours of Cron are in, such as "Europe/Rome". It
	// follows summer time. Empty means UTC. Only for Cron.
	Timezone string
	// CatchupPolicy says what happens after the server was down for some time.
	// "fire_once", the default and only choice, makes one Flow for all the
	// times that were missed. Only for EveryMS.
	CatchupPolicy string
	// OverlapPolicy says what to do when the Flow of the last time has not
	// ended yet: "allow" (the default) makes the next one all the same, "skip"
	// leaves this time out, "queue_after_previous" makes it once the last one
	// has ended, and "fail_schedule" stops the schedule in the state "failed".
	// Only for repeating schedules.
	OverlapPolicy string
	// OverlapRetryMS is how long "queue_after_previous" waits before it looks
	// again, in milliseconds. It doubles each time, up to 30 seconds. nil means
	// 1,000.
	OverlapRetryMS *int64
	// MaxFires ends the schedule after this many Flows; nil means no end.
	MaxFires *int64
	// EndAtMS ends the schedule at this time, in milliseconds since 1970; nil
	// means no end.
	EndAtMS *int64
	// Overwrite set to true replaces a schedule of the same id. Without it a
	// second one gives "ERR flow already exists". Set it when a service creates
	// its schedules each time it starts.
	Overwrite *bool
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS *int64
	// DeadlineMS is a time in milliseconds since 1970 after which the server
	// should not start on this request any more; nil means no such time.
	DeadlineMS *int64
}

// ScheduleListOptions chooses the schedules [Client.ScheduleList] returns. An
// empty value returns the active ones, the soonest due first.
//
//	failed := ferricstore.ScheduleListOptions{
//		State:      "failed",
//		TargetType: "report",
//		Count:      ferricstore.Int(20),
//	}
type ScheduleListOptions struct {
	// Kind keeps only "cron", "interval", "delay" or "one_shot" schedules.
	Kind string
	// State keeps only schedules in this state: "active" (the default),
	// "paused", "running", "completed", "failed" or "cancelled". "all" returns
	// every one.
	State string
	// Timezone keeps only schedules of this zone.
	Timezone string
	// TargetType keeps only schedules that make Flows of this type.
	TargetType string
	// FromMS keeps only schedules that are due at this time or later, in
	// milliseconds since 1970.
	FromMS *int64
	// ToMS keeps only schedules that are due at this time or earlier.
	ToMS *int64
	// Count is the most to return; nil means 100, and more than 1,000 counts as
	// 1,000.
	Count *int
	// Rev set to true lists the latest due first.
	Rev *bool
	// DeadlineMS is a time in milliseconds since 1970 after which the server
	// should not start on this request any more; nil means no such time.
	DeadlineMS *int64
}

// ScheduleStatusOptions holds the times of a call that pauses, resumes or
// deletes a schedule. An empty value is right outside of tests.
//
//	_, err := client.SchedulePause(ctx, "daily-report", ferricstore.ScheduleStatusOptions{})
type ScheduleStatusOptions struct {
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS *int64
	// DeadlineMS is a time in milliseconds since 1970 after which the server
	// should not start on this request any more; nil means no such time.
	DeadlineMS *int64
}

// ScheduleRecord is a schedule as the server keeps it: when it runs, what it
// makes, and how it went so far.
type ScheduleRecord struct {
	// ID is the name of the schedule.
	ID string
	// FlowID is the Flow in which the server keeps the schedule. Leave that
	// Flow alone; use the Schedule methods.
	FlowID string
	// Kind is "cron", "interval", "delay" or "one_shot".
	Kind string
	// State is "active", "paused", "running" while it makes a Flow,
	// "completed", "failed", or "cancelled" after it was deleted.
	State string
	// Target is the Flow it makes, as in [ScheduleOptions]. Texts come back as
	// []byte unless the client has a [JSONCodec].
	Target map[string]any
	// CreatedAtMS is when the schedule was created, in milliseconds since 1970.
	CreatedAtMS int64
	// EveryMS is the time between two runs in milliseconds; nil for other
	// kinds.
	EveryMS *int64
	// Timezone is the zone the hours of Cron are in.
	Timezone string
	// Cron is the rule of a cron schedule; empty for other kinds.
	Cron string
	// CatchupPolicy is "fire_once" for interval schedules and empty for others.
	CatchupPolicy string
	// CoalescedCount is how many missed times were made up for by one Flow
	// instead of one each, in all.
	CoalescedCount int64
	// LastCatchupAtMS is when it last made up for missed times; nil when it
	// never had to.
	LastCatchupAtMS *int64
	// LastCoalescedCount is how many missed times that was.
	LastCoalescedCount int64
	// OverlapPolicy says what happens when the last Flow has not ended yet. See
	// [ScheduleOptions].
	OverlapPolicy string
	// OverlapRetryMS is the first wait of "queue_after_previous", when it was
	// set.
	OverlapRetryMS *int64
	// NextRunAtMS is when it is next due; nil when it has ended.
	NextRunAtMS *int64
	// LastFireAtMS is when it last made a Flow; nil when it has not yet.
	LastFireAtMS *int64
	// FireCount is how many Flows it has made.
	FireCount int64
	// Attempts is how many times the server has tried again to make the present
	// Flow, or 0.
	Attempts int64
	// MaxFires is the number of Flows after which it ends, when it was set.
	MaxFires *int64
	// EndAtMS is the time at which it ends, when it was set.
	EndAtMS *int64
	// LastOverlapAtMS is the last time the Flow before was still in the way.
	LastOverlapAtMS *int64
	// LastOverlapTargetID is the Flow that was in the way.
	LastOverlapTargetID string
	// LastOverlapReason says so in words, such as "previous target still
	// active".
	LastOverlapReason string
	// LastSkippedAtMS is when a run was last left out.
	LastSkippedAtMS *int64
	// SkippedCount is how many runs were left out because of OverlapPolicy.
	SkippedCount int64
	// OverlapQueuedDueAtMS is the time of the run that waits for the Flow
	// before to end; nil when none waits.
	OverlapQueuedDueAtMS *int64
	// EndReason is why it ended: "one_shot_fired", "max_fires", "end_at_ms" or
	// "timestamp_limit". It is empty while the schedule goes on.
	EndReason string
	// LastPlanningError is why the next time could not be found, or empty.
	LastPlanningError string
	// LastTargetID is the id of the last Flow it made.
	LastTargetID string
	// Raw is the whole answer of the server, for fields this type has no name
	// for.
	Raw map[string]any
}

// ScheduleFireDueOptions limits one pass of [Client.ScheduleFireDue]. An empty
// value is fine.
//
//	pass := ferricstore.ScheduleFireDueOptions{Worker: "test", Limit: ferricstore.Int(10)}
type ScheduleFireDueOptions struct {
	// NowMS replaces the client's clock, so a test can pretend that it is
	// tomorrow. ferricstore2 ignores it and uses its own clock.
	NowMS *int64
	// Worker is your name, for the history; empty uses the server's.
	Worker string
	// LeaseMS is how long a schedule may take to make its Flow, in
	// milliseconds; nil means 30,000.
	LeaseMS *int64
	// BlockMS waits up to this many milliseconds for a schedule to become due;
	// nil does not wait. With 0 it waits without an end: the client disables
	// its default timeout so only ctx ends the wait, and uses a dedicated
	// waiting lane on a native connection.
	BlockMS *int64
	// Limit is the most schedules to run in this pass; nil means 100.
	Limit *int
	// DeadlineMS is a time in milliseconds since 1970 after which the server
	// should not start on this request any more; nil means no such time.
	DeadlineMS *int64
}

// ScheduleFireDueError is one schedule that could not make its Flow in a pass
// of [Client.ScheduleFireDue].
type ScheduleFireDueError struct {
	// ID is the name of the schedule.
	ID string
	// Reason is what went wrong.
	Reason string
}

// ScheduleFireDueResult says what one pass of [Client.ScheduleFireDue] did.
type ScheduleFireDueResult struct {
	// Claimed is how many due schedules it looked at.
	Claimed int64
	// Fired is how many Flows it made.
	Fired int64
	// Skipped is how many runs it left out because of their OverlapPolicy.
	Skipped int64
	// Coalesced is how many missed times were made up for by one Flow instead
	// of one each.
	Coalesced int64
	// Errors are the schedules that could not make their Flow.
	Errors []ScheduleFireDueError
	// ClaimError is set when the pass stopped early because the server could
	// not look for more schedules.
	ClaimError string
	// LastTargetID is the id of the last Flow it made, or empty.
	LastTargetID string
	// LastSkipReason is why it last left a run out, or empty.
	LastSkipReason string
	// Raw is the whole answer of the server, for fields this type has no name
	// for.
	Raw map[string]any
}

// ScheduleFireOptions says as of when [Client.ScheduleFire] runs a schedule. An
// empty value means now.
//
//	// make the report of yesterday morning again
//	yesterday := time.Now().Add(-24 * time.Hour).UnixMilli()
//	run, err := client.ScheduleFire(ctx, "daily-report", ferricstore.ScheduleFireOptions{FireAtMS: &yesterday})
type ScheduleFireOptions struct {
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS *int64
	// FireAtMS makes the Flow as if it were this time, in milliseconds since
	// 1970; nil means now.
	FireAtMS *int64
	// DeadlineMS is a time in milliseconds since 1970 after which the server
	// should not start on this request any more; nil means no such time.
	DeadlineMS *int64
}

// ScheduleFireResult says which Flow [Client.ScheduleFire] made, or why it made
// none.
type ScheduleFireResult struct {
	// Fired is 1 when it made a Flow, otherwise 0.
	Fired int64
	// Skipped is 1 when OverlapPolicy left this run out, otherwise 0.
	Skipped int64
	// TargetID is the id of the Flow it made, such as
	// "daily-report:1798149683336:1".
	TargetID string
	// Reason says why it made none, such as "previous target still active:
	// daily-report:1798149683336:1".
	Reason string
	// Schedule is the schedule after this run.
	Schedule ScheduleRecord
	// Raw is the whole answer of the server, for fields this type has no name
	// for.
	Raw map[string]any
}

// ScheduleCreate makes Flows by itself: every minute, on weekdays at nine, or
// once next Tuesday. The server keeps the schedule, so it goes on after a
// restart and needs no cron on some machine that nobody remembers. Each time it
// is due it makes one Flow, which a worker claims like any other.
//
//	_, err := client.ScheduleCreate(ctx, "daily-report", ferricstore.ScheduleOptions{
//		Cron:      "0 9 * * MON-FRI",
//		Timezone:  "Europe/Rome",
//		Overwrite: ferricstore.Bool(true), // the service creates it at each start
//		Target:    map[string]any{"type": "report", "payload": "sales"},
//	})
//
// Look at a mailbox every minute, but never twice at once:
//
//	_, err := client.ScheduleCreate(ctx, "mailbox", ferricstore.ScheduleOptions{
//		EveryMS:       ferricstore.Int64(60_000),
//		OverlapPolicy: "skip",
//		Target:        map[string]any{"type": "check_mail", "id_prefix": "mail"},
//	})
//
// An id that is taken gives "ERR flow already exists", also for some time after
// the schedule was deleted; Overwrite replaces it. For one piece of work at a
// later time you need no schedule: give the Flow a RunAtMS in [CreateOptions].
func (c *Client) ScheduleCreate(ctx context.Context, id string, opt ScheduleOptions) (ScheduleRecord, error) {
	if err := validateScheduleCreate(id, opt); err != nil {
		return ScheduleRecord{}, err
	}
	target, err := c.encodeScheduleTarget(opt.Target)
	if err != nil {
		return ScheduleRecord{}, err
	}
	args := []any{"FLOW.SCHEDULE.CREATE", id}
	appendOpt(&args, "KIND", canonicalAdminEnum(opt.Kind))
	appendInt64Ptr(&args, "AT_MS", opt.AtMS)
	appendInt64Ptr(&args, "DELAY_MS", opt.DelayMS)
	appendInt64Ptr(&args, "START_AT_MS", opt.StartAtMS)
	appendInt64Ptr(&args, "EVERY_MS", opt.EveryMS)
	appendOpt(&args, "CRON", opt.Cron)
	appendOpt(&args, "TIMEZONE", opt.Timezone)
	if target != nil {
		appendOpt(&args, "TARGET", target)
	}
	appendOpt(&args, "CATCHUP_POLICY", canonicalAdminEnum(opt.CatchupPolicy))
	appendOpt(&args, "OVERLAP_POLICY", canonicalAdminEnum(opt.OverlapPolicy))
	appendInt64Ptr(&args, "OVERLAP_RETRY_MS", opt.OverlapRetryMS)
	appendInt64Ptr(&args, "MAX_FIRES", opt.MaxFires)
	appendInt64Ptr(&args, "END_AT_MS", opt.EndAtMS)
	appendBoolPtr(&args, "OVERWRITE", opt.Overwrite)
	appendInt64Ptr(&args, "NOW", opt.NowMS)
	appendInt64Ptr(&args, "DEADLINE_MS", opt.DeadlineMS)
	value, err := c.typedReply(ctx, args...)
	return scheduleRecordWithCodec(value, err, c.codec)
}

// ScheduleGet reads one schedule, or returns nil when there is none. One that
// has ended or was deleted can still be read for a while; its State says so.
// deadlineMS nil is right for most callers.
//
//	schedule, err := client.ScheduleGet(ctx, "daily-report", nil)
//	if err != nil {
//		return err
//	}
//	if schedule != nil && schedule.NextRunAtMS != nil {
//		fmt.Println("next report at", time.UnixMilli(*schedule.NextRunAtMS))
//	}
func (c *Client) ScheduleGet(ctx context.Context, id string, deadlineMS *int64) (*ScheduleRecord, error) {
	if err := validateScheduleGet(id, deadlineMS); err != nil {
		return nil, err
	}
	args := []any{"FLOW.SCHEDULE.GET", id}
	appendInt64Ptr(&args, "DEADLINE_MS", deadlineMS)
	value, err := c.typedReply(ctx, args...)
	if err != nil || value == nil {
		return nil, err
	}
	result, err := scheduleRecordWithCodec(value, nil, c.codec)
	return &result, err
}

// ScheduleFire makes the Flow of a schedule now, without waiting for its time.
// Use it to try a new schedule, or for a "run now" button. The schedule itself
// goes on as planned.
//
//	run, err := client.ScheduleFire(ctx, "daily-report", ferricstore.ScheduleFireOptions{})
//	if err != nil {
//		return err
//	}
//	if run.Fired == 0 {
//		fmt.Println("not started:", run.Reason)
//	} else {
//		fmt.Println("started", run.TargetID)
//	}
func (c *Client) ScheduleFire(ctx context.Context, id string, opt ScheduleFireOptions) (ScheduleFireResult, error) {
	if err := validateScheduleFireOptions(id, opt); err != nil {
		return ScheduleFireResult{}, err
	}
	args := []any{"FLOW.SCHEDULE.FIRE", id}
	appendInt64Ptr(&args, "NOW", opt.NowMS)
	appendInt64Ptr(&args, "FIRE_AT_MS", opt.FireAtMS)
	appendInt64Ptr(&args, "DEADLINE_MS", opt.DeadlineMS)
	value, err := c.typedReply(ctx, args...)
	return scheduleFireResultWithCodec(value, err, c.codec)
}

// SchedulePause stops a schedule until [Client.ScheduleResume]. Use it while
// the system its Flows call is down. Flows it made before go on.
//
//	_, err := client.SchedulePause(ctx, "daily-report", ferricstore.ScheduleStatusOptions{})
func (c *Client) SchedulePause(ctx context.Context, id string, opt ScheduleStatusOptions) (ScheduleRecord, error) {
	return c.scheduleStatus(ctx, "FLOW.SCHEDULE.PAUSE", id, opt)
}

// ScheduleResume lets a paused schedule go on, from the next time it is due.
//
//	schedule, err := client.ScheduleResume(ctx, "daily-report", ferricstore.ScheduleStatusOptions{})
//	if err != nil {
//		return err
//	}
//	fmt.Println(schedule.State) // active
func (c *Client) ScheduleResume(ctx context.Context, id string, opt ScheduleStatusOptions) (ScheduleRecord, error) {
	return c.scheduleStatus(ctx, "FLOW.SCHEDULE.RESUME", id, opt)
}

// ScheduleDelete ends a schedule. The Flows it made stay.
//
//	err := client.ScheduleDelete(ctx, "daily-report", ferricstore.ScheduleStatusOptions{})
//
// It can still be read for a while, in the state "cancelled", and its id stays
// taken that long. To stop it only for some time use [Client.SchedulePause].
func (c *Client) ScheduleDelete(ctx context.Context, id string, opt ScheduleStatusOptions) error {
	if err := validateScheduleStatus(id, opt); err != nil {
		return err
	}
	args := []any{"FLOW.SCHEDULE.DELETE", id}
	appendInt64Ptr(&args, "NOW", opt.NowMS)
	appendInt64Ptr(&args, "DEADLINE_MS", opt.DeadlineMS)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return err
	}
	if !isOK(value) {
		return fmt.Errorf("FLOW.SCHEDULE.DELETE response must be OK")
	}
	return nil
}

func (c *Client) scheduleStatus(ctx context.Context, command, id string, opt ScheduleStatusOptions) (ScheduleRecord, error) {
	if err := validateScheduleStatus(id, opt); err != nil {
		return ScheduleRecord{}, err
	}
	args := []any{command, id}
	appendInt64Ptr(&args, "NOW", opt.NowMS)
	appendInt64Ptr(&args, "DEADLINE_MS", opt.DeadlineMS)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return ScheduleRecord{}, err
	}
	return scheduleRecordWithCodec(value, nil, c.codec)
}

// ScheduleFireDue makes the Flows of every schedule that is due. The server
// does this by itself all the time: you need it only in tests, or to see why
// nothing happens.
//
//	pass, err := client.ScheduleFireDue(ctx, ferricstore.ScheduleFireDueOptions{})
//	if err != nil {
//		return err
//	}
//	for _, failed := range pass.Errors {
//		fmt.Println(failed.ID, failed.Reason)
//	}
func (c *Client) ScheduleFireDue(ctx context.Context, opt ScheduleFireDueOptions) (ScheduleFireDueResult, error) {
	if err := validateScheduleFireDueOptions(opt); err != nil {
		return ScheduleFireDueResult{}, err
	}
	args := []any{"FLOW.SCHEDULE.FIRE_DUE"}
	appendInt64Ptr(&args, "NOW", opt.NowMS)
	appendOpt(&args, "WORKER", opt.Worker)
	appendInt64Ptr(&args, "LEASE_MS", opt.LeaseMS)
	appendInt64Ptr(&args, "BLOCK", opt.BlockMS)
	appendIntPtr(&args, "LIMIT", opt.Limit)
	appendInt64Ptr(&args, "DEADLINE_MS", opt.DeadlineMS)
	result, err := scheduleFireDueResult(c.typedReply(ctx, args...))
	if err != nil {
		return ScheduleFireDueResult{}, err
	}
	limit := effectiveFlowResponseLimit(
		opt.Limit, defaultFlowResponseLimitV080, 0,
	)
	if result.Claimed > int64(limit) {
		return ScheduleFireDueResult{}, fmt.Errorf(
			"FLOW.SCHEDULE.FIRE_DUE claimed %d schedules, limit is %d",
			result.Claimed,
			limit,
		)
	}
	return result, nil
}

// ScheduleList returns schedules, the soonest due first. Without options these
// are the active ones, at most 100.
//
//	schedules, err := client.ScheduleList(ctx, ferricstore.ScheduleListOptions{State: "all"})
//	if err != nil {
//		return err
//	}
//	for _, schedule := range schedules {
//		fmt.Println(schedule.ID, schedule.State, schedule.FireCount, "runs")
//	}
func (c *Client) ScheduleList(ctx context.Context, opt ScheduleListOptions) ([]ScheduleRecord, error) {
	if err := validateScheduleList(opt); err != nil {
		return nil, err
	}
	args := []any{"FLOW.SCHEDULE.LIST"}
	appendOpt(&args, "KIND", canonicalAdminEnum(opt.Kind))
	appendOpt(&args, "STATE", opt.State)
	appendOpt(&args, "TIMEZONE", opt.Timezone)
	appendOpt(&args, "TARGET_TYPE", opt.TargetType)
	appendInt64Ptr(&args, "FROM_MS", opt.FromMS)
	appendInt64Ptr(&args, "TO_MS", opt.ToMS)
	appendIntPtr(&args, "COUNT", opt.Count)
	appendBoolPtr(&args, "REV", opt.Rev)
	appendInt64Ptr(&args, "DEADLINE_MS", opt.DeadlineMS)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, err
	}
	if err := validateDefaultedFlowResponseLimit(
		"FLOW.SCHEDULE.LIST", value, opt.Count,
		defaultFlowResponseLimitV080, maxClampedFlowListItemsV080,
	); err != nil {
		return nil, err
	}
	maps, err := mapList(value, nil)
	if err != nil {
		return nil, err
	}
	out := make([]ScheduleRecord, 0, len(maps))
	for _, item := range maps {
		result, err := scheduleRecordFromMapWithCodec(item, c.codec)
		if err != nil {
			return nil, err
		}
		out = append(out, result)
	}
	return out, nil
}
