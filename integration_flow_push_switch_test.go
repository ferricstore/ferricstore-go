//go:build integration

package ferricstore

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func seedPartitionedFlows(t *testing.T, ctx context.Context, client *Client, flowType string, partitions []string, count int) {
	t.Helper()
	const batchSize = 500
	for start := 0; start < count; start += batchSize {
		end := min(count, start+batchSize)
		items := make([]CreateItem, 0, end-start)
		for i := start; i < end; i++ {
			items = append(items, CreateItem{
				ID:           fmt.Sprintf("%s-%d", flowType, i),
				PartitionKey: partitions[i%len(partitions)],
			})
		}
		if _, err := client.CreateMany(ctx, CreateManyOptions{
			Type:  flowType,
			State: "queued",
			Items: items,
		}); err != nil {
			t.Fatalf("seed CreateMany [%d:%d]: %v", start, end, err)
		}
	}
}

func totalFlowStateCount(ctx context.Context, client *Client, flowType string, partitions []string, field string) (int64, error) {
	var total int64
	for _, partition := range partitions {
		info, err := client.Info(ctx, flowType, partition, nil, nil)
		if err != nil {
			return 0, err
		}
		total += asInt64(info[field])
	}
	return total, nil
}

func watchMaxRunningFlows(ctx context.Context, client *Client, flowType string, partitions []string) (stop func() int64) {
	var maxRunning atomic.Int64
	watchCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			if running, err := totalFlowStateCount(watchCtx, client, flowType, partitions, "running"); err == nil {
				for {
					prev := maxRunning.Load()
					if running <= prev || maxRunning.CompareAndSwap(prev, running) {
						break
					}
				}
			}
			select {
			case <-watchCtx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return func() int64 {
		cancel()
		<-done
		return maxRunning.Load()
	}
}

func drainPushSubscriptionWithoutGranting(
	t *testing.T,
	ctx context.Context,
	sub *FlowPushSubscription,
	completer *Client,
	quiet time.Duration,
) int {
	t.Helper()
	drained := 0
	for {
		waitCtx, cancel := context.WithTimeout(ctx, quiet)
		batch, err := sub.Next(waitCtx)
		cancel()
		if err != nil {
			return drained
		}
		for _, job := range batch {
			if _, err := completer.Complete(ctx, CompleteOptions{
				ID:           job.ID,
				LeaseToken:   job.LeaseToken,
				FencingToken: job.FencingToken,
				PartitionKey: job.PartitionKey,
			}); err != nil {
				t.Fatalf("complete drained job %s: %v", job.ID, err)
			}
			drained++
		}
	}
}

func TestIntegrationPushSwitchRapidNoLeaseLeak(t *testing.T) {
	if integrationUsesHTTP() {
		t.Skip("push subscriptions require the native protocol")
	}
	ctx, cancel := integrationContext(t)
	defer cancel()

	subClient := integrationDirectClient(JSONCodec{})
	defer func() { _ = subClient.Close() }()
	workClient := integrationDirectClient(JSONCodec{})
	defer func() { _ = workClient.Close() }()
	watchClient := integrationDirectClient(JSONCodec{})
	defer func() { _ = watchClient.Close() }()

	runID := integrationSuffix("push-rapid")
	flowType := "go-push-rapid-" + runID
	partitions := []string{"p-0", "p-1", "p-2", "p-3"}
	const totalFlows = 5000
	seedPartitionedFlows(t, ctx, workClient, flowType, partitions, totalFlows)

	const initialCredits = 1
	sub, err := subClient.OpenPushSubscription(ctx, PushSubscriptionOptions{
		Claim: ClaimDueOptions{
			Type:         flowType,
			Worker:       "rapid-w",
			PartitionKey: "ANY",
			LeaseMS:      60_000,
		},
		InitialCredits: initialCredits,
		MaxBatch:       1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close(context.Background()) }()

	stopWatch := watchMaxRunningFlows(ctx, watchClient, flowType, partitions)

	var switches atomic.Int64
	var switchErrors atomic.Int64
	stopSwitch := make(chan struct{})
	switchDone := make(chan struct{})
	go func() {
		defer close(switchDone)
		for i := 0; ; i++ {
			select {
			case <-stopSwitch:
				return
			default:
			}
			rotCtx, rotCancel := context.WithTimeout(ctx, 2*time.Second)
			err := sub.UpdatePreferences(rotCtx, []string{partitions[i%len(partitions)]}, nil)
			rotCancel()
			if err != nil {
				switchErrors.Add(1)
			} else {
				switches.Add(1)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	completed := 0
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && completed < totalFlows {
		nextCtx, nextCancel := context.WithTimeout(ctx, 2*time.Second)
		batch, err := sub.Next(nextCtx)
		nextCancel()
		if err != nil {
			close(stopSwitch)
			<-switchDone
			maxRunning := stopWatch()
			t.Fatalf("push stalled after %d jobs and %d switches (maxRunning=%d): %v", completed, switches.Load(), maxRunning, err)
		}
		for _, job := range batch {
			if _, err := workClient.Complete(ctx, CompleteOptions{
				ID:           job.ID,
				LeaseToken:   job.LeaseToken,
				FencingToken: job.FencingToken,
				PartitionKey: job.PartitionKey,
			}); err != nil {
				t.Fatalf("complete %s: %v", job.ID, err)
			}
			completed++
		}
		if time.Now().Before(deadline) && completed < totalFlows {
			if err := sub.GrantCredits(ctx, len(batch)); err != nil {
				t.Fatalf("GrantCredits: %v", err)
			}
		}
	}

	close(stopSwitch)
	<-switchDone
	drained := drainPushSubscriptionWithoutGranting(t, ctx, sub, workClient, 350*time.Millisecond)
	if err := sub.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	maxRunning := stopWatch()
	finalRunning, err := totalFlowStateCount(ctx, watchClient, flowType, partitions, "running")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("rapid switch: completed=%d drained=%d switches=%d switchErrors=%d maxRunning=%d finalRunning=%d",
		completed, drained, switches.Load(), switchErrors.Load(), maxRunning, finalRunning)

	if completed == 0 {
		t.Fatal("expected completed jobs > 0")
	}
	if switches.Load() < 10 {
		t.Fatalf("expected >= 10 rapid switches, got %d (errors=%d)", switches.Load(), switchErrors.Load())
	}
	if maxRunning > initialCredits+2 {
		t.Fatalf("maxRunning=%d exceeded bound %d (leaked leased Flows during rapid switches)", maxRunning, initialCredits+2)
	}
	if finalRunning != 0 {
		t.Fatalf("finalRunning=%d after drain and Close, want 0 (leaked leased Flows)", finalRunning)
	}
}

func TestIntegrationPushSwitchSteadyNoStallOrLeak(t *testing.T) {
	if integrationUsesHTTP() {
		t.Skip("push subscriptions require the native protocol")
	}
	ctx, cancel := integrationContext(t)
	defer cancel()

	subClient := integrationDirectClient(JSONCodec{})
	defer func() { _ = subClient.Close() }()
	workClient := integrationDirectClient(JSONCodec{})
	defer func() { _ = workClient.Close() }()
	watchClient := integrationDirectClient(JSONCodec{})
	defer func() { _ = watchClient.Close() }()

	runID := integrationSuffix("push-steady")
	flowType := "go-push-steady-" + runID
	partitions := []string{"p-0", "p-1", "p-2", "p-3"}
	const totalFlows = 5000
	seedPartitionedFlows(t, ctx, workClient, flowType, partitions, totalFlows)

	const initialCredits = 1
	sub, err := subClient.OpenPushSubscription(ctx, PushSubscriptionOptions{
		Claim: ClaimDueOptions{
			Type:         flowType,
			Worker:       "steady-w",
			PartitionKey: "ANY",
			LeaseMS:      60_000,
		},
		InitialCredits: initialCredits,
		MaxBatch:       1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close(context.Background()) }()

	stopWatch := watchMaxRunningFlows(ctx, watchClient, flowType, partitions)

	var switches atomic.Int64
	stopSwitch := make(chan struct{})
	switchDone := make(chan struct{})
	go func() {
		defer close(switchDone)
		for i := 0; ; i++ {
			select {
			case <-stopSwitch:
				return
			case <-time.After(150 * time.Millisecond):
			}
			rotCtx, rotCancel := context.WithTimeout(ctx, 2*time.Second)
			if err := sub.UpdatePreferences(rotCtx, []string{partitions[i%len(partitions)]}, nil); err == nil {
				switches.Add(1)
			}
			rotCancel()
		}
	}()

	completed := 0
	stalls := 0
	var maxGap time.Duration
	last := time.Now()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) && completed < totalFlows {
		nextCtx, nextCancel := context.WithTimeout(ctx, 2*time.Second)
		batch, err := sub.Next(nextCtx)
		nextCancel()
		if err != nil {
			close(stopSwitch)
			<-switchDone
			maxRunning := stopWatch()
			t.Fatalf("steady switch stalled after %d jobs and %d switches (maxRunning=%d): %v", completed, switches.Load(), maxRunning, err)
		}
		if gap := time.Since(last); completed > 0 {
			if gap > maxGap {
				maxGap = gap
			}
			if gap > 500*time.Millisecond {
				stalls++
			}
		}
		for _, job := range batch {
			if _, err := workClient.Complete(ctx, CompleteOptions{
				ID:           job.ID,
				LeaseToken:   job.LeaseToken,
				FencingToken: job.FencingToken,
				PartitionKey: job.PartitionKey,
			}); err != nil {
				t.Fatalf("complete %s: %v", job.ID, err)
			}
			completed++
		}
		if time.Now().Before(deadline) && completed < totalFlows {
			if err := sub.GrantCredits(ctx, len(batch)); err != nil {
				t.Fatalf("GrantCredits: %v", err)
			}
		}
		last = time.Now()
	}

	close(stopSwitch)
	<-switchDone
	drained := drainPushSubscriptionWithoutGranting(t, ctx, sub, workClient, 350*time.Millisecond)
	if err := sub.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	maxRunning := stopWatch()
	finalRunning, err := totalFlowStateCount(ctx, watchClient, flowType, partitions, "running")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("steady switch: completed=%d drained=%d switches=%d stalls=%d maxGap=%s maxRunning=%d finalRunning=%d",
		completed, drained, switches.Load(), stalls, maxGap, maxRunning, finalRunning)

	if completed == 0 {
		t.Fatal("expected completed jobs > 0")
	}
	if switches.Load() < 10 {
		t.Fatalf("expected >= 10 steady switches, got %d", switches.Load())
	}
	if stalls > 0 {
		t.Fatalf("observed %d delivery stalls > 500ms (maxGap=%s); likely lost grant during switch", stalls, maxGap)
	}
	if maxRunning > initialCredits+2 {
		t.Fatalf("maxRunning=%d exceeded bound %d (leaked leased Flows during steady switches)", maxRunning, initialCredits+2)
	}
	if finalRunning != 0 {
		t.Fatalf("finalRunning=%d after drain and Close, want 0 (leaked leased Flows)", finalRunning)
	}
}

func TestIntegrationPushWorkerPoolNoLeaseLeakAndThreeWorkersShare(t *testing.T) {
	if integrationUsesHTTP() {
		t.Skip("push subscriptions require the native protocol")
	}
	ctx, cancel := integrationContext(t)
	defer cancel()

	// Part 1: pool push worker under repeated membership churn never leaks leased Flows or stalls.
	t.Run("PoolChurnNoLeaseLeak", func(t *testing.T) {
		subClient := integrationDirectClient(JSONCodec{})
		defer subClient.Close()
		workClient := integrationDirectClient(JSONCodec{})
		defer workClient.Close()
		watchClient := integrationDirectClient(JSONCodec{})
		defer watchClient.Close()

		runID := integrationSuffix("push-pool")
		flowType := "go-push-pool-" + runID
		poolName := "go-push-pool-name-" + runID
		partitions := []string{"p-0", "p-1", "p-2", "p-3"}
		const totalFlows = 5000
		seedPartitionedFlows(t, ctx, workClient, flowType, partitions, totalFlows)

		const initialCredits = 4
		sub, err := subClient.OpenPushSubscription(ctx, PushSubscriptionOptions{
			Claim: ClaimDueOptions{
				Type:         flowType,
				Worker:       "pool-push-main",
				PartitionKey: "ANY",
				LeaseMS:      60_000,
			},
			InitialCredits: initialCredits,
			MaxBatch:       2,
			WorkerPool: &WorkerPoolOptions{
				Pool:          poolName,
				PartitionKeys: partitions,
				TTLMS:         1_000, // heartbeat every 333ms
				Worker:        "pool-push-main",
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sub.Close(context.Background()) }()

		stopWatch := watchMaxRunningFlows(ctx, watchClient, flowType, partitions)

		// Churn peer workers in the pool so assigned partitions change repeatedly.
		stopChurn := make(chan struct{})
		churnDone := make(chan struct{})
		var activePeers []string
		var peersMu sync.Mutex
		go func() {
			defer close(churnDone)
			for i := 0; ; i++ {
				select {
				case <-stopChurn:
					return
				case <-time.After(220 * time.Millisecond):
				}
				peer := fmt.Sprintf("churn-peer-%d", i)
				if _, err := workClient.WorkerHeartbeat(ctx, WorkerHeartbeatOptions{
					Pool:          poolName,
					Worker:        peer,
					PartitionKeys: partitions,
					TTLMS:         5_000,
				}); err == nil {
					peersMu.Lock()
					activePeers = append(activePeers, peer)
					peersMu.Unlock()
				}
				if i > 0 {
					prev := fmt.Sprintf("churn-peer-%d", i-1)
					_ = workClient.WorkerLeave(ctx, poolName, prev)
				}
			}
		}()

		completed := 0
		initialSubID := sub.ID()
		var sawSubRotation bool
		deadline := time.Now().Add(3500 * time.Millisecond)
		for time.Now().Before(deadline) && completed < totalFlows {
			if sub.ID() != initialSubID {
				sawSubRotation = true
			}
			nextCtx, nextCancel := context.WithTimeout(ctx, 2*time.Second)
			batch, err := sub.Next(nextCtx)
			nextCancel()
			if err != nil {
				close(stopChurn)
				<-churnDone
				maxRunning := stopWatch()
				t.Fatalf("pool push worker stalled after %d jobs (maxRunning=%d): %v", completed, maxRunning, err)
			}
			for _, job := range batch {
				if _, err := workClient.Complete(ctx, CompleteOptions{
					ID:           job.ID,
					LeaseToken:   job.LeaseToken,
					FencingToken: job.FencingToken,
					PartitionKey: job.PartitionKey,
				}); err != nil {
					t.Fatalf("complete %s: %v", job.ID, err)
				}
				completed++
			}
			// Keep work active across multiple 333ms pool heartbeats even on fast CI runners.
			time.Sleep(2 * time.Millisecond)
			if time.Now().Before(deadline) && completed < totalFlows {
				if err := sub.GrantCredits(ctx, len(batch)); err != nil {
					t.Fatalf("GrantCredits: %v", err)
				}
			}
		}
		if sub.ID() != initialSubID {
			sawSubRotation = true
		}

		close(stopChurn)
		<-churnDone
		peersMu.Lock()
		for _, peer := range activePeers {
			_ = workClient.WorkerLeave(ctx, poolName, peer)
		}
		peersMu.Unlock()

		drained := drainPushSubscriptionWithoutGranting(t, ctx, sub, workClient, 400*time.Millisecond)
		if err := sub.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
		maxRunning := stopWatch()
		finalRunning, err := totalFlowStateCount(ctx, watchClient, flowType, partitions, "running")
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("pool push churn: completed=%d drained=%d rotated=%v maxRunning=%d finalRunning=%d",
			completed, drained, sawSubRotation, maxRunning, finalRunning)

		if completed == 0 {
			t.Fatal("expected completed jobs > 0")
		}
		if !sawSubRotation {
			t.Fatal("expected at least one subscription rotation during pool membership churn")
		}
		if maxRunning > initialCredits+2 {
			t.Fatalf("maxRunning=%d exceeded bound %d (leaked leased Flows during pool churn)", maxRunning, initialCredits+2)
		}
		if finalRunning != 0 {
			t.Fatalf("finalRunning=%d after drain and Close, want 0", finalRunning)
		}
	})

	// Part 2: 3 workers sharing a pool with default unique member names.
	t.Run("ThreeWorkersSharePool", func(t *testing.T) {
		adminClient := integrationDirectClient(JSONCodec{})
		defer func() { _ = adminClient.Close() }()

		runID := integrationSuffix("pool-3w")
		flowType := "go-pool-3w-" + runID
		poolName := "go-pool-3w-name-" + runID
		partitions := []string{"p-0", "p-1", "p-2", "p-3", "p-4", "p-5"}
		seedPartitionedFlows(t, ctx, adminClient, flowType, partitions, 120)

		clients := make([]*Client, 3)
		subs := make([]*FlowPushSubscription, 3)
		for i := range 3 {
			clients[i] = integrationDirectClient(JSONCodec{})
			defer func(c *Client) { _ = c.Close() }(clients[i])
			sub, err := clients[i].OpenPushSubscription(ctx, PushSubscriptionOptions{
				Claim: ClaimDueOptions{
					Type:         flowType,
					Worker:       "shared-worker-name", // same Claim.Worker; WorkerPool.Worker empty => unique auto names
					PartitionKey: "ANY",
					LeaseMS:      30_000,
				},
				InitialCredits: 4,
				MaxBatch:       2,
				WorkerPool: &WorkerPoolOptions{
					Pool:          poolName,
					PartitionKeys: partitions,
					TTLMS:         5_000,
				},
			})
			if err != nil {
				t.Fatalf("open worker %d: %v", i, err)
			}
			subs[i] = sub
		}

		listed, err := adminClient.ListWorkers(ctx, poolName, ListWorkersOptions{})
		if err != nil {
			t.Fatalf("ListWorkers: %v", err)
		}
		if listed.Count != 3 || len(listed.Workers) != 3 {
			t.Fatalf("ListWorkers = %+v, want 3 distinct pool members", listed)
		}
		var totalAssigned int64
		seen := make(map[string]struct{}, 3)
		for _, w := range listed.Workers {
			seen[w.Worker] = struct{}{}
			totalAssigned += w.Assigned
		}
		if len(seen) != 3 || totalAssigned != int64(len(partitions)) {
			t.Fatalf("unexpected 3-worker pool distribution: %+v", listed)
		}

		// Process all 120 Flows across the 3 push workers.
		var totalDone atomic.Int64
		var wg sync.WaitGroup
		errCh := make(chan error, 3)
		for i := range 3 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				completer := integrationDirectClient(JSONCodec{})
				defer func() { _ = completer.Close() }()
				for totalDone.Load() < 120 {
					nextCtx, nextCancel := context.WithTimeout(ctx, 250*time.Millisecond)
					batch, err := subs[idx].Next(nextCtx)
					nextCancel()
					if err != nil {
						continue
					}
					for _, job := range batch {
						if _, err := completer.Complete(ctx, CompleteOptions{
							ID:           job.ID,
							LeaseToken:   job.LeaseToken,
							FencingToken: job.FencingToken,
							PartitionKey: job.PartitionKey,
						}); err != nil {
							errCh <- fmt.Errorf("worker %d complete %s: %v", idx, job.ID, err)
							return
						}
						totalDone.Add(1)
					}
					if totalDone.Load() < 120 {
						if err := subs[idx].GrantCredits(ctx, len(batch)); err != nil {
							errCh <- fmt.Errorf("worker %d grant: %v", idx, err)
							return
						}
					}
				}
			}(i)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}

		for i, sub := range subs {
			if err := sub.Close(ctx); err != nil {
				t.Fatalf("close worker %d: %v", i, err)
			}
		}
		if totalDone.Load() != 120 {
			t.Fatalf("completed %d of 120 Flows across 3 workers", totalDone.Load())
		}
		afterPool, err := adminClient.ListWorkers(ctx, poolName, ListWorkersOptions{})
		if err != nil || afterPool.Count != 0 {
			t.Fatalf("pool after all 3 workers closed = (%+v, %v), want Count=0", afterPool, err)
		}
		finalRunning, err := totalFlowStateCount(ctx, adminClient, flowType, partitions, "running")
		if err != nil || finalRunning != 0 {
			t.Fatalf("finalRunning = (%d, %v), want 0", finalRunning, err)
		}
	})
}
