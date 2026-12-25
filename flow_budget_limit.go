package ferricstore

import (
	"context"
	"errors"
)

// BudgetResult is a budget and, after a call about one reservation, that
// reservation. See [Client.BudgetReserve].
type BudgetResult struct {
	// Scope is the name of the budget, such as "llm-tokens".
	Scope string
	// Status is the state of the reservation: "reserved", "committed" or
	// "released". It is empty when the budget itself was read.
	Status string
	// Limit is how much there is in one window.
	Limit int64
	// WindowMS is how long a window lasts, in milliseconds.
	WindowMS int64
	// WindowStartMS is when this window began, in milliseconds since 1970. The
	// next one starts at WindowStartMS + WindowMS with nothing used.
	WindowStartMS int64
	// Used is how much was spent or is set aside in this window.
	Used int64
	// Remaining is how much is left in this window.
	Remaining int64
	// OverBudget is true when commits came out higher than their reservations
	// and Used passed Limit.
	OverBudget bool
	// ReservationsCount is how many reservations were made in this window.
	ReservationsCount int64
	// ReservationID is the name of the reservation: commit or release it with
	// this.
	ReservationID string
	// ReservedAmount is how much this reservation set aside.
	ReservedAmount int64
	// ActualAmount is what it really cost, once committed.
	ActualAmount int64
	// Usage holds your own notes from [Client.BudgetCommit], such as the name
	// of the model.
	Usage map[string]any
	// OverageAmount is how much more it cost than was reserved, or 0.
	OverageAmount int64
	// ReservedAtMS is when the reservation was made.
	ReservedAtMS int64
	// SettledAtMS is when it was committed or released, or 0.
	SettledAtMS int64
	// Raw is the whole answer of the server, for fields this type has no name
	// for.
	Raw map[string]any
}

// LimitLeaseState is what one process holds of a limit. See
// [Client.LimitLease].
type LimitLeaseState struct {
	// ShardID is the number the process gave itself.
	ShardID int64
	// Epoch counts the changes of the limit; a higher one is newer.
	Epoch int64
	// ExpiresAtMS is when the credits go back by themselves, in milliseconds
	// since 1970, unless the lease is taken again before.
	ExpiresAtMS int64
	// Available is how many credits can still be spent.
	Available int64
	// InUse is how many are spent and not yet released.
	InUse int64
	// PendingReclaim is how many the server waits to get back.
	PendingReclaim int64
	// DrainRate is the server's estimate of how fast the credits are used.
	DrainRate float64
	// LastSpendAtMS is when a credit was last spent, or 0.
	LastSpendAtMS int64
	// Raw is what the server sent for this lease, for fields this type has no
	// name for.
	Raw map[string]any
}

// LimitResult is a limit with what each process holds of it. See
// [Client.LimitLease].
type LimitResult struct {
	// Scope is the name of the limit, such as "old-db". Limits that come from a
	// policy are called "flow-running:" and a hash.
	Scope string
	// Limit is how many credits there are in all.
	Limit int64
	// Free is how many credits nobody holds.
	Free int64
	// Epoch counts the changes of the limit; a higher one is newer.
	Epoch int64
	// ConfigVersion is the version of the setting the limit comes from, or 0.
	ConfigVersion int64
	// PolicyVersionHash names the policy the limit comes from; empty for one
	// you made with [Client.LimitLease].
	PolicyVersionHash string
	// Leases is what each process holds, by its shard number.
	Leases map[int64]LimitLeaseState
	// Lease is what the calling process holds, after [Client.LimitLease] and
	// [Client.LimitSpend]; otherwise nil.
	Lease *LimitLeaseState
	// ReservationIDs are the credits that [Client.LimitSpend] spent. Keep them:
	// [Client.LimitRelease] needs them.
	ReservationIDs []string
	// Raw is the whole answer of the server, for fields this type has no name
	// for.
	Raw map[string]any
}

// LimitReleaseOptions says which credits to give back. See
// [Client.LimitRelease].
//
//	spent, err := client.LimitSpend(ctx, "old-db", 0, 1, nil)
//	if err != nil {
//		return err
//	}
//	back := ferricstore.LimitReleaseOptions{ShardID: 0, ReservationIDs: spent.ReservationIDs}
type LimitReleaseOptions struct {
	// ShardID is the number that spent the credits.
	ShardID int64
	// ReservationIDs are the ones [Client.LimitSpend] returned, 1 to 1,000,
	// each once.
	ReservationIDs []string
	// NowMS replaces the client's clock, for tests. ferricstore2 ignores it and
	// uses its own clock.
	NowMS *int64
	// DeadlineMS is a time in milliseconds since 1970 after which the server
	// should not start on this request any more; nil means no such time.
	DeadlineMS *int64
}

// BudgetReserve sets part of a budget aside before you spend it: tokens of a
// language model, cents, text messages. Because every worker reserves first,
// ten of them together stay under the budget, also while their calls still run.
// Afterwards say what it cost with [Client.BudgetCommit], or give it back with
// [Client.BudgetRelease].
//
// scope names the budget and amount is in any whole unit you like. limit and
// windowMS say how much there is in how long; they are needed the first time a
// scope is used. reservationID is your name for this reservation: the same one
// again reserves nothing more, which makes a retry safe. With "" the server
// makes one up. nowMS is for tests: pass nil.
//
//	// at most 1,000,000 tokens an hour, over all workers
//	limit, hour := int64(1_000_000), int64(time.Hour/time.Millisecond)
//	reserved, err := client.BudgetReserve(ctx, "llm-tokens", 4_000, &limit, &hour, job.ID+":answer", nil)
//	if err != nil {
//		return err // nothing was reserved: do not make the call
//	}
//	fmt.Println("left this hour:", reserved.Remaining)
//
// A budget that has not that much left refuses, with a [GovernanceError] that
// says when to come back:
//
//	limit, hour := int64(1_000_000), int64(time.Hour/time.Millisecond)
//	_, err := client.BudgetReserve(ctx, "llm-tokens", 4_000, &limit, &hour, job.ID+":answer", nil)
//	var refused *ferricstore.GovernanceError
//	if errors.As(err, &refused) {
//		slog.Info("no budget left", "again in", refused.RetryAfter)
//	}
//
// To cap how many things run at once, use [Client.LimitLease] instead.
func (c *Client) BudgetReserve(ctx context.Context, scope string, amount int64, limit, windowMS *int64, reservationID string, nowMS *int64) (BudgetResult, error) {
	if err := validateBudgetReserve(scope, amount, limit, windowMS, reservationID, nowMS); err != nil {
		return BudgetResult{}, err
	}
	args := []any{"FLOW.BUDGET.RESERVE", scope, "AMOUNT", amount}
	appendInt64Ptr(&args, "LIMIT", limit)
	appendInt64Ptr(&args, "WINDOW_MS", windowMS)
	appendOpt(&args, "RESERVATION_ID", reservationID)
	appendInt64Ptr(&args, "NOW", nowMS)
	return budgetResult(c.typedReply(ctx, args...))
}

// BudgetCommit says what a reserved call really cost. What was set aside and
// not used is free again. The cost may also be more than was reserved.
//
// usage holds notes of your own for reports, or nil. nowMS is for tests: pass
// nil.
//
//	// 4,000 tokens were reserved, and the answer took 1,250
//	budget, err := client.BudgetCommit(ctx, "llm-tokens", "chat-7:answer", 1_250,
//		map[string]any{"model": "small"}, nil)
//	if err != nil {
//		return err
//	}
//	fmt.Println("left this hour:", budget.Remaining)
func (c *Client) BudgetCommit(ctx context.Context, scope, reservationID string, actualAmount int64, usage map[string]any, nowMS *int64) (BudgetResult, error) {
	if err := validateBudgetSettlement(scope, reservationID, &actualAmount, nowMS); err != nil {
		return BudgetResult{}, err
	}
	if err := validateGovernanceUsage(usage); err != nil {
		return BudgetResult{}, err
	}
	args := []any{"FLOW.BUDGET.COMMIT", scope, "RESERVATION_ID", reservationID, "ACTUAL_AMOUNT", actualAmount}
	if usage != nil {
		args = append(args, "USAGE", usage)
	}
	appendInt64Ptr(&args, "NOW", nowMS)
	return budgetResult(c.typedReply(ctx, args...))
}

// BudgetRelease gives a whole reservation back, because the call was never
// made. nowMS is for tests: pass nil.
//
//	_, err := client.BudgetRelease(ctx, "llm-tokens", "chat-7:answer", nil)
//
// A reservation that is neither committed nor released counts as used until its
// window ends.
func (c *Client) BudgetRelease(ctx context.Context, scope, reservationID string, nowMS *int64) (BudgetResult, error) {
	if err := validateBudgetSettlement(scope, reservationID, nil, nowMS); err != nil {
		return BudgetResult{}, err
	}
	args := []any{"FLOW.BUDGET.RELEASE", scope, "RESERVATION_ID", reservationID}
	appendInt64Ptr(&args, "NOW", nowMS)
	return budgetResult(c.typedReply(ctx, args...))
}

// BudgetGet reads one budget, or returns nil when nothing was ever reserved in
// it.
//
//	budget, err := client.BudgetGet(ctx, "llm-tokens")
//	if err != nil {
//		return err
//	}
//	if budget != nil && budget.Remaining < budget.Limit/10 {
//		slog.Warn("less than a tenth of the tokens left", "used", budget.Used)
//	}
func (c *Client) BudgetGet(ctx context.Context, scope string) (*BudgetResult, error) {
	if err := validateGovernanceScope("scope", scope); err != nil {
		return nil, err
	}
	value, err := c.typedReply(ctx, "FLOW.BUDGET.GET", scope)
	if err != nil || value == nil {
		return nil, err
	}
	result, err := budgetResult(value, nil)
	return &result, err
}

// BudgetList returns the budgets, or the one named by scope. partitionKey is
// used as the scope when scope is empty. limit nil means 100, and more than
// 1,000 counts as 1,000.
//
//	budgets, err := client.BudgetList(ctx, "", "", nil)
//	if err != nil {
//		return err
//	}
//	for _, budget := range budgets {
//		fmt.Printf("%s: %d of %d used\n", budget.Scope, budget.Used, budget.Limit)
//	}
func (c *Client) BudgetList(ctx context.Context, scope, partitionKey string, limit *int) ([]BudgetResult, error) {
	if err := validateAdminList(scope, partitionKey, limit); err != nil {
		return nil, err
	}
	args := []any{"FLOW.BUDGET.LIST"}
	appendGovernanceScopeFilter(&args, scope, partitionKey)
	appendIntPtr(&args, "LIMIT", limit)
	value, err := c.typedReply(ctx, args...)
	maps, err := mapListWithLimit(
		"FLOW.BUDGET.LIST", limit,
		defaultFlowResponseLimitV080, maxClampedFlowListItemsV080,
		value, err,
	)
	if err != nil {
		return nil, err
	}
	out := make([]BudgetResult, 0, len(maps))
	for _, item := range maps {
		result, err := budgetResultFromMap(item)
		if err != nil {
			return nil, err
		}
		out = append(out, result)
	}
	return out, nil
}

// LimitLease takes part of a limit for this process. A limit is how many of
// something may happen at once over all processes, such as connections to an
// old database. Each process leases some credits, spends one for each thing it
// starts with [Client.LimitSpend], and gives it back with
// [Client.LimitRelease].
//
// shardID says who is asking: a number from 0, below the server's number of
// shards (16 unless configured), different for each process. amount is 1 to
// 1,000. The credits are yours for ttlMS milliseconds; ask again before that to
// keep them. When the process dies they go back by themselves. limit is how
// many there are in all, and is needed the first time. nowMS is for tests: pass
// nil.
//
//	// 20 connections in all; this process takes 5 of them for a minute
//	all := int64(20)
//	held, err := client.LimitLease(ctx, "old-db", 0, 5, 60_000, &all, nil)
//	if err != nil {
//		return err
//	}
//	fmt.Println("may open", held.Lease.Available, "connections")
//
// To cap how many Flows of a state run at once you need none of this: set
// MaxRunning in a [FlowStatePolicy]. For an amount per hour use
// [Client.BudgetReserve].
func (c *Client) LimitLease(ctx context.Context, scope string, shardID, amount, ttlMS int64, limit, nowMS *int64) (LimitResult, error) {
	if err := validateLimitLease(scope, shardID, amount, ttlMS, limit, nowMS); err != nil {
		return LimitResult{}, err
	}
	args := []any{"FLOW.LIMIT.LEASE", scope, "SHARD_ID", shardID, "AMOUNT", amount, "TTL_MS", ttlMS}
	appendInt64Ptr(&args, "LIMIT", limit)
	appendInt64Ptr(&args, "NOW", nowMS)
	return limitResult(c.typedReply(ctx, args...))
}

// LimitSpend uses credits this process has leased, before it starts what they
// stand for. Give them back when it has ended. nowMS is for tests: pass nil.
//
//	spent, err := client.LimitSpend(ctx, "old-db", 0, 1, nil)
//	if err != nil {
//		return err // all are in use: try later
//	}
//	defer client.LimitRelease(ctx, "old-db", ferricstore.LimitReleaseOptions{
//		ShardID: 0, ReservationIDs: spent.ReservationIDs,
//	})
//	// connect to the database here
//
// When the credits are used up the command is refused with a [GovernanceError]
// whose Reason is [GovernanceLimitExhausted]. To have credits come back by
// themselves when the process dies, use [Client.LimitSpendWithOptions].
func (c *Client) LimitSpend(ctx context.Context, scope string, shardID, amount int64, nowMS *int64) (LimitResult, error) {
	return c.LimitSpendWithOptions(ctx, scope, LimitSpendOptions{ShardID: shardID, Amount: amount, NowMS: nowMS})
}

// LimitSpendOptions says which credits [Client.LimitSpendWithOptions] uses.
//
//	// one connection, for a minute at most
//	one := ferricstore.LimitSpendOptions{ShardID: 0, Amount: 1, TTLMS: 60_000}
type LimitSpendOptions struct {
	// ShardID is the number that leased the credits.
	ShardID int64
	// Amount is how many credits to use, 1 to 1,000.
	Amount int64
	// TTLMS gives the credits back by themselves after this many milliseconds,
	// for when the process dies before it does. 0 keeps them until
	// [Client.LimitRelease].
	TTLMS int64
	// NowMS replaces the server's clock, for tests. ferricstore2 ignores it.
	NowMS *int64
}

// LimitSpendWithOptions is [Client.LimitSpend] with a time after which the
// credits go back by themselves.
//
//	spent, err := client.LimitSpendWithOptions(ctx, "old-db", ferricstore.LimitSpendOptions{
//		ShardID: 0, Amount: 1, TTLMS: 60_000,
//	})
//	var refused *ferricstore.GovernanceError
//	if errors.As(err, &refused) {
//		return nil // all are in use: try later
//	}
//	if err != nil {
//		return err
//	}
//	fmt.Println(len(spent.ReservationIDs), "to give back when the work is done")
func (c *Client) LimitSpendWithOptions(ctx context.Context, scope string, opt LimitSpendOptions) (LimitResult, error) {
	if err := validateLimitMutation(scope, opt.ShardID, opt.Amount, opt.NowMS); err != nil {
		return LimitResult{}, err
	}
	if opt.TTLMS < 0 {
		return LimitResult{}, errors.New("flow limit ttl milliseconds must be positive")
	}
	args := []any{"FLOW.LIMIT.SPEND", scope, "SHARD_ID", opt.ShardID, "AMOUNT", opt.Amount}
	appendTime(&args, "TTL_MS", opt.TTLMS)
	appendInt64Ptr(&args, "NOW", opt.NowMS)
	return limitResult(c.typedReply(ctx, args...))
}

// LimitRelease gives spent credits back, because the thing they stood for has
// ended. The next [Client.LimitSpend] can use them.
//
//	spent, err := client.LimitSpend(ctx, "old-db", 0, 1, nil)
//	if err != nil {
//		return err
//	}
//	_, err = client.LimitRelease(ctx, "old-db", ferricstore.LimitReleaseOptions{
//		ShardID:        0,
//		ReservationIDs: spent.ReservationIDs,
//	})
//
// The credits stay leased by this process until the lease ends.
func (c *Client) LimitRelease(ctx context.Context, scope string, opt LimitReleaseOptions) (LimitResult, error) {
	reservationIDs, err := validateLimitReleaseOptions(scope, opt)
	if err != nil {
		return LimitResult{}, err
	}
	args := []any{"FLOW.LIMIT.RELEASE", scope, "SHARD_ID", opt.ShardID}
	args = append(args, "RESERVATION_IDS", reservationIDs)
	appendInt64Ptr(&args, "NOW", opt.NowMS)
	appendInt64Ptr(&args, "DEADLINE_MS", opt.DeadlineMS)
	return limitResult(c.typedReply(ctx, args...))
}

// LimitGet reads one limit, or returns nil when there is none of that name.
// nowMS is for tests: pass nil.
//
//	limit, err := client.LimitGet(ctx, "old-db", nil)
//	if err != nil {
//		return err
//	}
//	if limit != nil {
//		fmt.Printf("%d of %d are taken\n", limit.Limit-limit.Free, limit.Limit)
//	}
func (c *Client) LimitGet(ctx context.Context, scope string, nowMS *int64) (*LimitResult, error) {
	if err := validateLimitGet(scope, nowMS); err != nil {
		return nil, err
	}
	args := []any{"FLOW.LIMIT.GET", scope}
	appendInt64Ptr(&args, "NOW", nowMS)
	value, err := c.typedReply(ctx, args...)
	if err != nil || value == nil {
		return nil, err
	}
	result, err := limitResult(value, nil)
	return &result, err
}

// LimitList returns the limits, those of policies too, or the one named by
// scope. partitionKey is used as the scope when scope is empty. limit nil means
// 100, and more than 1,000 counts as 1,000. nowMS is for tests: pass nil.
//
//	limits, err := client.LimitList(ctx, "", "", ferricstore.Int(50), nil)
//	if err != nil {
//		return err
//	}
//	for _, limit := range limits {
//		fmt.Println(limit.Scope, limit.Free, "of", limit.Limit, "free")
//	}
func (c *Client) LimitList(ctx context.Context, scope, partitionKey string, limit *int, nowMS *int64) ([]LimitResult, error) {
	if err := validateLimitList(scope, partitionKey, limit, nowMS); err != nil {
		return nil, err
	}
	args := []any{"FLOW.LIMIT.LIST"}
	appendGovernanceScopeFilter(&args, scope, partitionKey)
	appendIntPtr(&args, "LIMIT", limit)
	appendInt64Ptr(&args, "NOW", nowMS)
	value, err := c.typedReply(ctx, args...)
	if err == nil {
		value, err = normalizeLimitListLeaseKeys(value)
	}
	maps, err := mapListWithLimit(
		"FLOW.LIMIT.LIST", limit,
		defaultFlowResponseLimitV080, maxClampedFlowListItemsV080,
		value, err,
	)
	if err != nil {
		return nil, err
	}
	out := make([]LimitResult, 0, len(maps))
	for _, item := range maps {
		result, err := limitResultFromMap(item)
		if err != nil {
			return nil, err
		}
		out = append(out, result)
	}
	return out, nil
}
