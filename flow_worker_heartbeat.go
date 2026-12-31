package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

const (
	maxWorkerPoolNameBytes    = 256
	maxWorkerPoolPartitions   = 1_024
	minWorkerHeartbeatTTLMS   = int64(1_000)
	maxWorkerHeartbeatTTLMS   = int64(600_000)
	defaultWorkerHeartbeatTTL = int64(30_000)
	maxListWorkersLimit       = 1_000
)

// ErrWorkerHeartbeatUnsupported is returned when FLOW.WORKER_HEARTBEAT,
// FLOW.WORKER_LEAVE, or FLOW.WORKERS is called against a server that does not
// advertise worker_heartbeat (requires ferricstore2 0.2.18 or newer).
var ErrWorkerHeartbeatUnsupported = errors.New("ferricstore server does not support worker heartbeats; requires ferricstore2 0.2.18 or newer")

// WorkerHeartbeatOptions configures [Client.WorkerHeartbeat]. Pool, Worker,
// and PartitionKeys are required.
//
//	result, err := client.WorkerHeartbeat(ctx, ferricstore.WorkerHeartbeatOptions{
//		Pool:          "render",
//		Worker:        "gpu-1",
//		PartitionKeys: []string{"anime", "photo", "comic"},
//		TTLMS:         30_000,
//	})
type WorkerHeartbeatOptions struct {
	// Pool names the worker pool sharing PartitionKeys (1 to 256 UTF-8 bytes).
	Pool string
	// Worker uniquely names this worker inside Pool (1 to 256 UTF-8 bytes).
	Worker string
	// PartitionKeys lists the candidate partitions this worker can serve
	// (1 to 1,024 non-empty names, each at most 256 UTF-8 bytes).
	PartitionKeys []string
	// TTLMS is how long the worker counts as alive without another heartbeat,
	// from 1,000 to 600,000 milliseconds; 0 uses the server default of 30,000.
	TTLMS int64
}

// WorkerHeartbeatResult is the server reply from [Client.WorkerHeartbeat]
// reporting the partitions assigned to this worker and the pool state.
type WorkerHeartbeatResult struct {
	// AssignedPartitions are the partitions from PartitionKeys assigned to this
	// worker, in the order they were given.
	AssignedPartitions []string
	// Workers is the number of live workers currently in the pool.
	Workers int64
	// Epoch grows whenever a worker joins, leaves, or changes its partitions,
	// and is 0 while the pool is empty.
	Epoch int64
	// Settling is true while the leader may not yet have heard from every live
	// worker after startup or failover. Keep prior partitions when Settling is
	// true, adopting AssignedPartitions only if none are held yet.
	Settling bool
}

// ListWorkersOptions filters [Client.ListWorkers].
//
//	pool, err := client.ListWorkers(ctx, "render", ferricstore.ListWorkersOptions{
//		Limit: 50,
//	})
type ListWorkersOptions struct {
	// Limit is the maximum number of live workers to return, from 1 to 1,000;
	// 0 uses the server default of 100.
	Limit int
}

// WorkerPoolMember describes one live worker returned by [Client.ListWorkers].
type WorkerPoolMember struct {
	// Worker is the unique name of this live worker in the pool.
	Worker string
	// ExpiresInMS is how many milliseconds remain before this worker's
	// heartbeat expires without renewal.
	ExpiresInMS int64
	// Assigned is how many partitions are currently assigned to this worker.
	Assigned int64
}

// WorkerPoolList is the server reply from [Client.ListWorkers].
type WorkerPoolList struct {
	// Count is the total number of live workers in the pool.
	Count int64
	// Epoch grows whenever pool membership or partition lists change, and is 0
	// while the pool is empty.
	Epoch int64
	// Settling is true while the leader is still waiting for workers to check
	// in after startup or leadership change.
	Settling bool
	// Workers lists up to Limit live workers ordered by worker name.
	Workers []WorkerPoolMember
}

// WorkerHeartbeat announces that a worker is alive in a pool and returns the
// partitions assigned to it by rendezvous hashing (FLOW.WORKER_HEARTBEAT).
// Repeat at one third of TTLMS. Needs ferricstore2 0.2.18 or newer.
//
//	reply, err := client.WorkerHeartbeat(ctx, ferricstore.WorkerHeartbeatOptions{
//		Pool:          "render",
//		Worker:        "gpu-1",
//		PartitionKeys: []string{"anime", "photo", "comic", "sketch"},
//		TTLMS:         30_000,
//	})
//	if err != nil {
//		return err
//	}
//	fmt.Println("assigned:", reply.AssignedPartitions, "settling:", reply.Settling)
func (c *Client) WorkerHeartbeat(ctx context.Context, opt WorkerHeartbeatOptions) (WorkerHeartbeatResult, error) {
	if err := validateWorkerHeartbeatOptions(opt); err != nil {
		return WorkerHeartbeatResult{}, err
	}
	args := make([]any, 0, 6+len(opt.PartitionKeys))
	args = append(args, "FLOW.WORKER_HEARTBEAT", opt.Pool, opt.Worker)
	if opt.TTLMS > 0 {
		args = append(args, "TTL", opt.TTLMS)
	}
	args = append(args, "PARTITIONS", len(opt.PartitionKeys))
	for _, key := range opt.PartitionKeys {
		args = append(args, key)
	}
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return WorkerHeartbeatResult{}, wrapWorkerHeartbeatError(err)
	}
	return decodeWorkerHeartbeatResult(value)
}

// WorkerLeave removes a worker from its pool immediately so other workers take
// over its partitions right away (FLOW.WORKER_LEAVE). Call it on clean shutdown
// after finishing or releasing held Flows. It succeeds even if the worker is no
// longer present. Needs ferricstore2 0.2.18 or newer.
//
//	if err := client.WorkerLeave(ctx, "render", "gpu-1"); err != nil {
//		return err
//	}
func (c *Client) WorkerLeave(ctx context.Context, pool, worker string) error {
	if err := validateWorkerPoolName("pool", pool); err != nil {
		return err
	}
	if err := validateWorkerPoolName("worker", worker); err != nil {
		return err
	}
	if err := c.typedStatus(ctx, "FLOW.WORKER_LEAVE", pool, worker); err != nil {
		return wrapWorkerHeartbeatError(err)
	}
	return nil
}

// ListWorkers lists the live workers currently registered in a pool
// (FLOW.WORKERS). Needs ferricstore2 0.2.18 or newer.
//
//	pool, err := client.ListWorkers(ctx, "render", ferricstore.ListWorkersOptions{Limit: 100})
//	if err != nil {
//		return err
//	}
//	fmt.Println("live workers:", pool.Count, "epoch:", pool.Epoch)
func (c *Client) ListWorkers(ctx context.Context, pool string, opt ListWorkersOptions) (WorkerPoolList, error) {
	if err := validateWorkerPoolName("pool", pool); err != nil {
		return WorkerPoolList{}, err
	}
	if opt.Limit < 0 || opt.Limit > maxListWorkersLimit {
		return WorkerPoolList{}, fmt.Errorf("FLOW.WORKERS Limit must be between 1 and %d", maxListWorkersLimit)
	}
	args := []any{"FLOW.WORKERS", pool}
	if opt.Limit > 0 {
		args = append(args, "LIMIT", opt.Limit)
	}
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return WorkerPoolList{}, wrapWorkerHeartbeatError(err)
	}
	return decodeWorkerPoolList(value)
}

func validateWorkerPoolName(field, value string) error {
	if len(value) == 0 || len(value) > maxWorkerPoolNameBytes {
		return fmt.Errorf("worker heartbeat %s must be between 1 and %d bytes", field, maxWorkerPoolNameBytes)
	}
	return nil
}

func validateWorkerHeartbeatTTL(ttlMS int64) error {
	if ttlMS == 0 {
		return nil
	}
	if ttlMS < minWorkerHeartbeatTTLMS || ttlMS > maxWorkerHeartbeatTTLMS {
		return fmt.Errorf(
			"worker heartbeat TTLMS must be between %d and %d",
			minWorkerHeartbeatTTLMS, maxWorkerHeartbeatTTLMS,
		)
	}
	return nil
}

func validateWorkerHeartbeatPartitions(keys []string) error {
	if len(keys) == 0 || len(keys) > maxWorkerPoolPartitions {
		return fmt.Errorf("worker heartbeat PartitionKeys must contain between 1 and %d partitions", maxWorkerPoolPartitions)
	}
	for _, key := range keys {
		if len(key) == 0 || len(key) > maxWorkerPoolNameBytes {
			return fmt.Errorf("worker heartbeat partition key must be between 1 and %d bytes", maxWorkerPoolNameBytes)
		}
	}
	return nil
}

func validateWorkerHeartbeatOptions(opt WorkerHeartbeatOptions) error {
	if err := validateWorkerPoolName("pool", opt.Pool); err != nil {
		return err
	}
	if err := validateWorkerPoolName("worker", opt.Worker); err != nil {
		return err
	}
	if err := validateWorkerHeartbeatPartitions(opt.PartitionKeys); err != nil {
		return err
	}
	return validateWorkerHeartbeatTTL(opt.TTLMS)
}

func decodeWorkerHeartbeatResult(value any) (WorkerHeartbeatResult, error) {
	mapping, err := nativeMap(value)
	if err != nil {
		return WorkerHeartbeatResult{}, fmt.Errorf("decode FLOW.WORKER_HEARTBEAT response: %w", err)
	}
	assigned, err := decodeRequiredStringList(mapping, "assigned_partitions", "worker heartbeat")
	if err != nil {
		return WorkerHeartbeatResult{}, err
	}
	workers, err := requiredResponseInt64Field(mapping, "workers", "worker heartbeat")
	if err != nil {
		return WorkerHeartbeatResult{}, err
	}
	epoch, err := requiredResponseInt64Field(mapping, "epoch", "worker heartbeat")
	if err != nil {
		return WorkerHeartbeatResult{}, err
	}
	settling, err := requiredResponseBoolField(mapping, "settling", "worker heartbeat")
	if err != nil {
		return WorkerHeartbeatResult{}, err
	}
	return WorkerHeartbeatResult{
		AssignedPartitions: assigned,
		Workers:            workers,
		Epoch:              epoch,
		Settling:           settling,
	}, nil
}

func decodeWorkerPoolList(value any) (WorkerPoolList, error) {
	mapping, err := nativeMap(value)
	if err != nil {
		return WorkerPoolList{}, fmt.Errorf("decode FLOW.WORKERS response: %w", err)
	}
	count, err := requiredResponseInt64Field(mapping, "count", "worker list")
	if err != nil {
		return WorkerPoolList{}, err
	}
	epoch, err := requiredResponseInt64Field(mapping, "epoch", "worker list")
	if err != nil {
		return WorkerPoolList{}, err
	}
	settling, err := requiredResponseBoolField(mapping, "settling", "worker list")
	if err != nil {
		return WorkerPoolList{}, err
	}
	rawWorkers, exists := mapping["workers"]
	if !exists || rawWorkers == nil {
		return WorkerPoolList{}, errors.New("decode worker list workers: missing array field")
	}
	items, ok := rawWorkers.([]any)
	if !ok {
		return WorkerPoolList{}, fmt.Errorf("decode worker list workers: expected array, got %T", rawWorkers)
	}
	workers := make([]WorkerPoolMember, 0, len(items))
	for index, item := range items {
		entry, err := nativeMap(item)
		if err != nil {
			return WorkerPoolList{}, fmt.Errorf("decode worker list entry %d: %w", index, err)
		}
		name, err := requiredResponseStringField(entry, "worker", "worker list entry")
		if err != nil {
			return WorkerPoolList{}, err
		}
		expiresInMS, err := requiredResponseInt64Field(entry, "expires_in_ms", "worker list entry")
		if err != nil {
			return WorkerPoolList{}, err
		}
		assigned, err := requiredResponseInt64Field(entry, "assigned", "worker list entry")
		if err != nil {
			return WorkerPoolList{}, err
		}
		workers = append(workers, WorkerPoolMember{
			Worker:      name,
			ExpiresInMS: expiresInMS,
			Assigned:    assigned,
		})
	}
	return WorkerPoolList{
		Count:    count,
		Epoch:    epoch,
		Settling: settling,
		Workers:  workers,
	}, nil
}

func decodeRequiredStringList(mapping map[string]any, field, context string) ([]string, error) {
	raw, exists := mapping[field]
	if !exists || raw == nil {
		return nil, fmt.Errorf("decode %s %s: missing array field", context, field)
	}
	if stringsList, ok := raw.([]string); ok {
		out := make([]string, len(stringsList))
		copy(out, stringsList)
		return out, nil
	}
	items, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("decode %s %s: expected array, got %T", context, field, raw)
	}
	out := make([]string, len(items))
	for index, item := range items {
		text, err := responseString(item, nil)
		if err != nil {
			return nil, fmt.Errorf("decode %s %s[%d]: %w", context, field, index, err)
		}
		out[index] = text
	}
	return out, nil
}

func requiredResponseBoolField(mapping map[string]any, field, context string) (bool, error) {
	raw, exists := mapping[field]
	if !exists || raw == nil {
		return false, fmt.Errorf("decode %s %s: missing boolean field", context, field)
	}
	value, ok := raw.(bool)
	if !ok {
		return false, fmt.Errorf("decode %s %s: expected boolean, got %T", context, field, raw)
	}
	return value, nil
}

func wrapWorkerHeartbeatError(err error) error {
	if err == nil || errors.Is(err, ErrWorkerHeartbeatUnsupported) {
		return err
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "unknown command") ||
		strings.Contains(lower, "unsupported opcode") ||
		strings.Contains(lower, "unknown opcode") {
		return fmt.Errorf("%w: %w", ErrWorkerHeartbeatUnsupported, err)
	}
	return err
}
