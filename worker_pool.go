package ferricstore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

const (
	workerPoolLeaveTimeout      = 2 * time.Second
	workerPoolStopWaitTimeout   = 2 * time.Second
	workerPoolMaxRPCTimeout     = 10 * time.Second
	workerPoolMinRPCTimeout     = time.Second
	workerPoolMaxPreferCap      = 16
	workerPoolGeneratedIDPrefix = "worker"
)

var workerPoolInstanceSeq atomic.Uint64

// WorkerPoolOptions opts a worker or push subscription into server-assigned
// partition preference via FLOW.WORKER_HEARTBEAT (ferricstore2 0.2.18 or newer).
// Leave WorkerPool nil on [WorkerOptions] or [PushSubscriptionOptions] to keep
// heartbeat commands off completely.
//
//	options := ferricstore.WorkerOptions{
//		PartitionKey: "ANY",
//		WorkerPool: &ferricstore.WorkerPoolOptions{
//			Pool:          "render",
//			PartitionKeys: []string{"anime", "photo", "comic", "sketch"},
//			TTLMS:         30_000,
//		},
//	}
//	_ = options
type WorkerPoolOptions struct {
	// Pool names the worker pool sharing PartitionKeys (1 to 256 UTF-8 bytes).
	Pool string
	// PartitionKeys lists the candidate partitions this worker can serve
	// (1 to 1,024 non-empty names, each at most 256 UTF-8 bytes).
	PartitionKeys []string
	// TTLMS is how long this worker counts as alive without another heartbeat,
	// from 1,000 to 600,000 milliseconds; 0 uses the server default of 30,000.
	// Periodic heartbeats repeat every TTLMS / 3.
	TTLMS int64
	// Worker uniquely names this worker inside Pool (1 to 256 UTF-8 bytes).
	// Leave empty to generate a unique name per worker instance.
	Worker string
}

func validateWorkerPoolOptions(opt WorkerPoolOptions) error {
	if err := validateWorkerPoolName("pool", opt.Pool); err != nil {
		return err
	}
	if opt.Worker != "" {
		if err := validateWorkerPoolName("worker", opt.Worker); err != nil {
			return err
		}
	}
	if err := validateWorkerHeartbeatPartitions(opt.PartitionKeys); err != nil {
		return err
	}
	return validateWorkerHeartbeatTTL(opt.TTLMS)
}

func snapshotWorkerPoolOptions(opt *WorkerPoolOptions) *WorkerPoolOptions {
	if opt == nil {
		return nil
	}
	copied := *opt
	copied.PartitionKeys = append([]string(nil), opt.PartitionKeys...)
	return &copied
}

func resolveWorkerPoolMemberName(explicit, fallbackPrefix string) string {
	if explicit != "" {
		return explicit
	}
	prefix := fallbackPrefix
	if prefix == "" {
		prefix = workerPoolGeneratedIDPrefix
	}
	var raw [16]byte
	var suffix string
	if _, err := rand.Read(raw[:]); err == nil {
		suffix = hex.EncodeToString(raw[:])
	} else {
		suffix = fmt.Sprintf("%d-%d", time.Now().UnixNano(), workerPoolInstanceSeq.Add(1))
	}
	maxPrefix := maxWorkerPoolNameBytes - 1 - len(suffix)
	prefix = truncateUTF8Bytes(prefix, maxPrefix)
	if prefix == "" {
		return truncateUTF8Bytes(suffix, maxWorkerPoolNameBytes)
	}
	return prefix + "-" + suffix
}

// truncateUTF8Bytes truncates s to at most maxBytes bytes without splitting a
// multi-byte UTF-8 sequence.
func truncateUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	cut := 0
	for cut < len(s) {
		_, size := utf8.DecodeRuneInString(s[cut:])
		if cut+size > maxBytes {
			break
		}
		cut += size
	}
	return s[:cut]
}

// capAssignedPartitions slices assigned partitions to fit the server's
// preferred-partition limit (16) and combined pair limit (64).
func capAssignedPartitions(assigned []string, preferStatesCount int) []string {
	if len(assigned) == 0 {
		return nil
	}
	limit := min(workerPoolMaxPreferCap, maxClaimPreferPairs/max(1, preferStatesCount))
	if len(assigned) > limit {
		assigned = assigned[:limit]
	}
	return append([]string(nil), assigned...)
}

type workerPoolKeeper struct {
	client   *Client
	pool     string
	worker   string
	keys     []string
	ttlMS    int64
	interval time.Duration
	logger   *slog.Logger
	onChange func([]string)

	ctx       context.Context
	cancel    context.CancelFunc
	done      chan struct{}
	stopOnce  sync.Once
	leaveOnce sync.Once

	mu       sync.Mutex
	assigned []string
}

func startWorkerPoolKeeper(
	ctx context.Context,
	client *Client,
	fallbackWorker string,
	opt WorkerPoolOptions,
	logger *slog.Logger,
	onChange func([]string),
) (*workerPoolKeeper, error) {
	if err := validateWorkerPoolOptions(opt); err != nil {
		return nil, err
	}
	ttlMS := opt.TTLMS
	if ttlMS == 0 {
		ttlMS = defaultWorkerHeartbeatTTL
	}
	interval := time.Duration(ttlMS/3) * time.Millisecond
	if interval <= 0 {
		interval = time.Millisecond
	}
	member := resolveWorkerPoolMemberName(opt.Worker, fallbackWorker)
	keys := append([]string(nil), opt.PartitionKeys...)
	if ctx == nil {
		ctx = context.Background()
	}
	initial, err := client.WorkerHeartbeat(ctx, WorkerHeartbeatOptions{
		Pool:          opt.Pool,
		Worker:        member,
		PartitionKeys: keys,
		TTLMS:         ttlMS,
	})
	if err != nil {
		return nil, err
	}
	loopCtx, cancel := context.WithCancel(context.Background())
	keeper := &workerPoolKeeper{
		client:   client,
		pool:     opt.Pool,
		worker:   member,
		keys:     keys,
		ttlMS:    ttlMS,
		interval: interval,
		logger:   logger,
		onChange: onChange,
		ctx:      loopCtx,
		cancel:   cancel,
		done:     make(chan struct{}),
		assigned: append([]string(nil), initial.AssignedPartitions...),
	}
	go keeper.run()
	return keeper, nil
}

func (k *workerPoolKeeper) setOnChange(fn func([]string)) {
	if k == nil {
		return
	}
	k.mu.Lock()
	k.onChange = fn
	k.mu.Unlock()
}

func (k *workerPoolKeeper) assignedSnapshot() []string {
	if k == nil {
		return nil
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]string(nil), k.assigned...)
}

func (k *workerPoolKeeper) preferredPartitions(preferStatesCount int) []string {
	if k == nil {
		return nil
	}
	k.mu.Lock()
	assigned := k.assigned
	k.mu.Unlock()
	return capAssignedPartitions(assigned, preferStatesCount)
}

func (k *workerPoolKeeper) applyHeartbeat(res WorkerHeartbeatResult) ([]string, func([]string), bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if res.Settling && len(k.assigned) > 0 {
		// While the leader is settling after startup or failover, keep the
		// partitions this worker already held.
		return nil, nil, false
	}
	changed := !slices.Equal(k.assigned, res.AssignedPartitions)
	k.assigned = append([]string(nil), res.AssignedPartitions...)
	if !changed || k.onChange == nil {
		return nil, nil, false
	}
	return append([]string(nil), k.assigned...), k.onChange, true
}

func (k *workerPoolKeeper) run() {
	defer close(k.done)
	ticker := time.NewTicker(k.interval)
	defer ticker.Stop()
	rpcTimeout := min(max(time.Duration(k.ttlMS)*time.Millisecond, workerPoolMinRPCTimeout), workerPoolMaxRPCTimeout)
	for {
		select {
		case <-k.ctx.Done():
			return
		case <-ticker.C:
		}
		rpcCtx, cancel := context.WithTimeout(k.ctx, rpcTimeout)
		res, err := k.client.WorkerHeartbeat(rpcCtx, WorkerHeartbeatOptions{
			Pool:          k.pool,
			Worker:        k.worker,
			PartitionKeys: k.keys,
			TTLMS:         k.ttlMS,
		})
		cancel()
		if k.ctx.Err() != nil {
			return
		}
		if err != nil {
			// Failed periodic heartbeats must never stop claiming; keep the
			// last assigned partitions and retry on the next interval.
			// Log only a fixed reason label so raw transport/client errors
			// cannot leak request credentials into logs.
			workerLogger(k.logger).Warn("ferricstore: periodic worker pool heartbeat failed; keeping current partitions",
				"pool", k.pool, "worker", k.worker, "reason", workerHeartbeatErrorReason(err))
			continue
		}
		if updated, cb, notify := k.applyHeartbeat(res); notify {
			cb(updated)
		}
	}
}

func (k *workerPoolKeeper) stopLoop() {
	if k == nil {
		return
	}
	k.stopOnce.Do(func() {
		k.cancel()
		timer := time.NewTimer(workerPoolStopWaitTimeout)
		defer timer.Stop()
		select {
		case <-k.done:
		case <-timer.C:
		}
	})
}

func (k *workerPoolKeeper) stopAsync() {
	if k == nil {
		return
	}
	k.cancel()
}

func (k *workerPoolKeeper) leaveBestEffort() {
	if k == nil || k.client.isClosed() {
		return
	}
	k.leaveOnce.Do(func() {
		leaveCtx, cancel := context.WithTimeout(context.Background(), workerPoolLeaveTimeout)
		defer cancel()
		_ = k.client.WorkerLeave(leaveCtx, k.pool, k.worker)
	})
}

func (k *workerPoolKeeper) stopAndLeave() {
	if k == nil {
		return
	}
	k.stopLoop()
	k.leaveBestEffort()
}

func heartbeatOnceForRunOnce(
	ctx context.Context,
	client *Client,
	fallbackWorker string,
	opt WorkerPoolOptions,
	preferStatesCount int,
) ([]string, error) {
	if err := validateWorkerPoolOptions(opt); err != nil {
		return nil, err
	}
	member := resolveWorkerPoolMemberName(opt.Worker, fallbackWorker)
	res, err := client.WorkerHeartbeat(ctx, WorkerHeartbeatOptions{
		Pool:          opt.Pool,
		Worker:        member,
		PartitionKeys: opt.PartitionKeys,
		TTLMS:         opt.TTLMS,
	})
	if err != nil {
		return nil, err
	}
	return capAssignedPartitions(res.AssignedPartitions, preferStatesCount), nil
}

// workerHeartbeatErrorReason maps a heartbeat error to a fixed label so raw
// transport or client errors (which CodeQL traces from client credentials)
// are never written directly to logs.
func workerHeartbeatErrorReason(err error) string {
	if err == nil {
		return "none"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline_exceeded"
	}
	if errors.Is(err, context.Canceled) {
		return "context_canceled"
	}
	if isAuthOrRevokedLoginError(err) {
		return "auth_or_permission"
	}
	if _, ok := nativeErrorValue(err); ok {
		lower := strings.ToLower(err.Error())
		if strings.Contains(lower, "busy") || strings.Contains(lower, "reroute") {
			return "reroute_or_busy"
		}
		return "server_error"
	}
	var httpErr *HTTPError
	if errors.As(err, &httpErr) && httpErr != nil {
		return "http_error"
	}
	return "transport_error"
}
