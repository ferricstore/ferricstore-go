# Schedules

A report every weekday at nine. A mailbox that is looked at every minute. A
reminder next Tuesday. A schedule makes a Flow each time it is due, and a worker
claims it like any other. The server keeps the schedule, so it goes on after a
restart, and there is no cron on some machine that nobody remembers.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

func main() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer func() { _ = client.Close() }()

	// Each time the service starts. Overwrite makes that harmless.
	schedule, err := client.ScheduleCreate(ctx, "schedules-daily-report", ferricstore.ScheduleOptions{
		Cron:     "0 9 * * MON-FRI",
		Timezone: "America/New_York",
		Target: map[string]any{
			"type":      "schedules-report",
			"state":     "queued",
			"payload":   "sales",
			"id_prefix": "report-",
		},
		Overwrite: ferricstore.Bool(true),
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("next report at", time.UnixMilli(*schedule.NextRunAtMS))

	// Do not wait for nine o'clock to see whether it works.
	if _, err := client.ScheduleFire(ctx, "schedules-daily-report", ferricstore.ScheduleFireOptions{}); err != nil {
		log.Fatal(err)
	}
	reports := ferricstore.NewQueueClient(client).Queue("schedules-report")
	worker := reports.Worker("reporter-1", func(ctx context.Context, job ferricstore.FlowRecord) error {
		fmt.Printf("writing the %s report\n", job.Payload)
		return nil
	}, ferricstore.WorkerOptions{})
	if _, err := worker.RunOnce(ctx); err != nil {
		log.Fatal(err)
	}
}
```

It prints something like:

```text
next report at 2026-12-25 16:00:00 +0200
writing the sales report
```

For one piece of work at a later time you need no schedule: give the Flow a
`RunAtMS` ([Later](queues.md#later)).

## When

Set one of these:

| Field | It runs | Example |
|---|---|---|
| `Cron` | at the times of a cron rule: minute, hour, day of month, month, day of week | `"*/15 * * * *"`, every quarter of an hour |
| `EveryMS` | again and again, with this many milliseconds between | `ferricstore.Int64(60_000)` |
| `DelayMS` | once, this long from now | `ferricstore.Int64(3_600_000)` |
| `AtMS` | once, at this time | milliseconds since 1970 |

`Timezone` belongs to `Cron` and follows summer time; left out, the hours are in
UTC. `MaxFires` and `EndAtMS` end a schedule that repeats.

## What it makes

`Target` is the Flow, with the names of the server:

- `type` is required; `state` is `queued` when left out.
- `id_prefix` begins the ids of a schedule that repeats; each Flow gets
  `<prefix>:<time>:<count>`. Left out, the schedule's own id is used. A fixed `id`
  is only for a schedule that runs once.
- `partition_key`, `priority`, `payload`, `payload_ref`, `values`, `value_refs`,
  `correlation_id` and `run_at_ms` work as on a create.

## When the last one is still running

The import takes seventy seconds and starts every minute. `OverlapPolicy` says what
then happens:

| Value | At the next time |
|---|---|
| `allow` (the default) | the next Flow is made all the same |
| `skip` | this time is left out |
| `queue_after_previous` | the Flow is made once the last one has ended |
| `fail_schedule` | the schedule stops, in the state `failed` |

```go
_, err := client.ScheduleCreate(ctx, "mailbox", ferricstore.ScheduleOptions{
	EveryMS:       ferricstore.Int64(60_000),
	OverlapPolicy: "skip",
	Target:        map[string]any{"type": "check_mail", "id_prefix": "mail"},
	Overwrite:     ferricstore.Bool(true),
})
if err != nil {
	return err
}
```

## After the server was down

A schedule with `EveryMS` makes **one** Flow for all the times it missed, and runs
again one full interval later. `LastCoalescedCount` says how many times that one
Flow stands for. This is the `CatchupPolicy` `"fire_once"`, the only one there is,
and only for `EveryMS`. A cron schedule that is behind goes forward one time for
each Flow it makes.

## Looking after them

```go
_, err := client.SchedulePause(ctx, "daily-report", ferricstore.ScheduleStatusOptions{})
if err != nil {
	return err
}
_, err = client.ScheduleResume(ctx, "daily-report", ferricstore.ScheduleStatusOptions{})
if err != nil {
	return err
}
schedules, err := client.ScheduleList(ctx, ferricstore.ScheduleListOptions{Count: ferricstore.Int(100)})
if err != nil {
	return err
}
for _, schedule := range schedules {
	fmt.Println(schedule.ID, schedule.State, schedule.FireCount, "runs")
}
if err := client.ScheduleDelete(ctx, "daily-report", ferricstore.ScheduleStatusOptions{}); err != nil {
	return err
}
```

- A paused schedule goes on from the next time it is due.
- A deleted one can still be read for a while, and its id stays taken that long;
  `Overwrite` replaces it.
- `State` may be `running` for a moment, while the server makes the Flow.
- When the next time cannot be found, `State` is `failed`, `EndReason` is
  `planning_failed` and `LastPlanningError` says why.
- Times that may be missing, such as `NextRunAtMS`, are pointers: `nil` means that
  there is none.

`ScheduleFireDue` runs everything that is due in one pass. The server does that by
itself. You need the call in tests, or when the server's scheduler was switched off,
as in this repository's `docker-compose.yml`. `Errors` in its answer are schedules
that could not make their Flow; `ClaimError` says that the pass stopped early.

## Next

[Queue workers](queues.md) · [Budgets and limits](governance.md)
