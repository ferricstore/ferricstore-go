//go:build integration

package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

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

func TestIntegrationPushPoolSwitchRefusedRetriesOncePerHeartbeat(t *testing.T) {
	if integrationUsesHTTP() {
		t.Skip("push subscriptions require the native protocol")
	}
	ctx, cancel := integrationContext(t)
	defer cancel()

	handler := &captureWarnHandler{}
	prevLogger := slog.Default()
	slog.SetDefault(slog.New(handler))
	defer slog.SetDefault(prevLogger)

	subClient := integrationDirectClient(JSONCodec{})
	defer func() { _ = subClient.Close() }()
	peerClient := integrationDirectClient(JSONCodec{})
	defer func() { _ = peerClient.Close() }()

	runID := integrationSuffix("push-refused")
	flowType := "go-push-refused-" + runID
	poolName := "go-push-refused-pool-" + runID
	partitions := []string{"p-0", "p-1", "p-2", "p-3"}

	baseOpt := PushSubscriptionOptions{
		Claim: ClaimDueOptions{
			Type:         flowType,
			Worker:       "refused-w",
			PartitionKey: "ANY",
			LeaseMS:      30_000,
		},
		InitialCredits: 1,
		MaxBatch:       1,
		WorkerPool: &WorkerPoolOptions{
			Pool:          poolName,
			PartitionKeys: partitions,
			TTLMS:         1_000, // heartbeat every 333ms
			Worker:        "refused-main",
		},
	}
	sub, err := subClient.OpenPushSubscription(ctx, baseOpt)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close(context.Background()) }()
	initialID := sub.ID()

	// Fill all remaining 63 subscription slots on the same connection (server cap = 64).
	auxOpt := PushSubscriptionOptions{
		Claim:          baseOpt.Claim,
		InitialCredits: 0,
		MaxBatch:       1,
	}
	aux := make([]*FlowPushSubscription, 0, 63)
	defer func() {
		for _, a := range aux {
			if a != nil {
				_ = a.Close(context.Background())
			}
		}
	}()
	for i := range 63 {
		a, err := subClient.OpenPushSubscription(ctx, auxOpt)
		if err != nil {
			t.Fatalf("open auxiliary push subscription %d/63: %v", i+1, err)
		}
		aux = append(aux, a)
	}

	// Add a peer worker (with matching 1000ms TTL so server settling finishes
	// within ~500ms even on a freshly started node) so assigned partitions change
	// while all 64 slots are occupied.
	peerPool, err := startWorkerPoolKeeper(ctx, peerClient, "refused-peer", WorkerPoolOptions{
		Pool:          poolName,
		PartitionKeys: partitions,
		TTLMS:         1_000,
		Worker:        "refused-peer",
	}, nil, nil)
	if err != nil {
		t.Fatalf("start peer worker pool keeper: %v", err)
	}
	defer peerPool.stopAndLeave()

	// Wait until the first warning arrives (once the brief startup settling window
	// clears), then wait across 4+ additional heartbeats (~1.5s) while all 64 slots
	// remain full to confirm bounded retries and strictly 1 warning per failure streak.
	warnDeadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(warnDeadline) {
		if n, _ := handler.countForPool(poolName); n >= 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(1500 * time.Millisecond)
	if sub.ID() != initialID {
		t.Fatalf("subscription switched from %d to %d while all 64 slots were full", initialID, sub.ID())
	}
	warnsWhileFull, recs := handler.countForPool(poolName)
	if warnsWhileFull != 1 {
		t.Fatalf("warning count while refused across ~5 heartbeats = %d (%+v), want exactly 1", warnsWhileFull, recs)
	}
	if reason := recs[0].attrs["reason"]; reason == "" {
		t.Fatalf("warning log missing fixed reason attribute: %+v", recs[0])
	}

	// Free 1 slot: the next periodic heartbeat MUST retry and switch cleanly!
	if err := aux[0].Close(ctx); err != nil {
		t.Fatalf("close aux[0]: %v", err)
	}
	aux[0] = nil

	deadline := time.Now().Add(2500 * time.Millisecond)
	for time.Now().Before(deadline) && sub.ID() == initialID {
		time.Sleep(50 * time.Millisecond)
	}
	switchedID := sub.ID()
	if switchedID == initialID {
		t.Fatalf("subscription stayed stuck on %d after freeing slot across >5 heartbeats", initialID)
	}
	// Monotonic IDs 1..64 were the initial + 63 aux subs; every refused switch
	// attempt consumes 1 ID, so switchedID-65 bounds total tries during refusal.
	refusedTries := switchedID - 65
	if refusedTries < 2 || refusedTries > 15 {
		t.Fatalf("unexpected refused switch attempt count %d (switchedID=%d), want bounded ~1 per 333ms heartbeat", refusedTries, switchedID)
	}

	// Sub 1 still holds its 1 unconsumed credit in draining, so all 64 slots are
	// already occupied again (1 draining + 1 active + 62 aux). Leaving the peer
	// triggers a second rebalance while full: warning flag must have reset after success.
	peerPool.stopAndLeave()

	secondWarnDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(secondWarnDeadline) {
		if n, _ := handler.countForPool(poolName); n >= 2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(1100 * time.Millisecond)
	warnsAfterSecond, recs2 := handler.countForPool(poolName)
	if warnsAfterSecond != 2 {
		t.Fatalf("warning count after second refusal streak = %d (%+v), want 2", warnsAfterSecond, recs2)
	}
	if err := aux[1].Close(ctx); err != nil {
		t.Fatalf("close aux[1]: %v", err)
	}
	aux[1] = nil
	deadline = time.Now().Add(2500 * time.Millisecond)
	for time.Now().Before(deadline) && sub.ID() == switchedID {
		time.Sleep(50 * time.Millisecond)
	}
	if sub.ID() == switchedID {
		t.Fatalf("subscription stayed stuck on %d after second slot release", switchedID)
	}
	t.Logf("refused pool switch: initial=%d switched1=%d switched2=%d warns=%d reason=%s",
		initialID, switchedID, sub.ID(), warnsAfterSecond, recs[0].attrs["reason"])
}

func TestIntegrationPushSwitchTimeoutCleansUpSlot(t *testing.T) {
	if integrationUsesHTTP() {
		t.Skip("push subscriptions require the native protocol")
	}
	addr, pid, stopServer := startEphemeralFerricStoreForPushTest(t)
	defer stopServer()

	ctx, cancel := integrationContext(t)
	defer cancel()

	client := NewClient(addr, WithNativeOptions(
		WithNativeHeartbeat(0, 0),
		WithNativeReconnect(0),
	))
	defer func() { _ = client.Close() }()
	workClient := NewClient(addr)
	defer func() { _ = workClient.Close() }()

	flowType := "go-push-timeout-" + integrationSuffix("sigstop")
	sub, err := client.OpenPushSubscription(ctx, PushSubscriptionOptions{
		Claim: ClaimDueOptions{
			Type:             flowType,
			Worker:           "timeout-w",
			PartitionKey:     "ANY",
			PreferPartitions: []string{"p-0"},
			LeaseMS:          30_000,
		},
		InitialCredits: 1,
		MaxBatch:       1,
	})
	if err != nil {
		t.Fatalf("OpenPushSubscription: %v", err)
	}
	defer func() { _ = sub.Close(context.Background()) }()

	// Consume the 1 initial credit so baseline switch unsubscribes sub1 cleanly
	// without leaving a draining subscription occupying an extra server slot.
	if _, err := workClient.Create(ctx, CreateOptions{
		ID: flowType + "-pre", Type: flowType, State: "queued", PartitionKey: "p-0",
	}); err != nil {
		t.Fatalf("seed pre-pause Flow: %v", err)
	}
	preBatch, err := sub.Next(ctx)
	if err != nil || len(preBatch) != 1 {
		t.Fatalf("pre-pause Next = (%+v, %v), want 1 job", preBatch, err)
	}
	if _, err := workClient.Complete(ctx, CompleteOptions{
		ID: preBatch[0].ID, LeaseToken: preBatch[0].LeaseToken, FencingToken: preBatch[0].FencingToken, PartitionKey: preBatch[0].PartitionKey,
	}); err != nil {
		t.Fatalf("complete pre-pause job: %v", err)
	}

	// Baseline switch before pause succeeds.
	if err := sub.UpdatePreferences(ctx, []string{"p-1"}, nil); err != nil {
		t.Fatalf("baseline UpdatePreferences before SIGSTOP: %v", err)
	}
	beforeID := sub.ID()

	// Pause the isolated child server, force a replacement SUBSCRIBE timeout, then resume!
	if err := syscall.Kill(pid, syscall.SIGSTOP); err != nil {
		t.Fatalf("SIGSTOP child %d: %v", pid, err)
	}
	resumed := false
	defer func() {
		if !resumed {
			_ = syscall.Kill(pid, syscall.SIGCONT)
		}
	}()
	waitForProcessStopped(pid)

	shortCtx, shortCancel := context.WithTimeout(ctx, 400*time.Millisecond)
	timeoutErr := sub.UpdatePreferences(shortCtx, []string{"p-2"}, nil)
	shortCancel()

	if err := syscall.Kill(pid, syscall.SIGCONT); err != nil {
		t.Fatalf("SIGCONT child %d: %v", pid, err)
	}
	resumed = true

	if !errors.Is(timeoutErr, context.DeadlineExceeded) {
		t.Fatalf("UpdatePreferences while server SIGSTOP'd = %v, want context.DeadlineExceeded", timeoutErr)
	}
	if sub.ID() != beforeID {
		t.Fatalf("sub.ID() changed to %d after timed-out switch, want %d", sub.ID(), beforeID)
	}

	// Let server process queued late SUBSCRIBE + best-effort UNSUBSCRIBE.
	time.Sleep(500 * time.Millisecond)

	// Connection must remain healthy: next 3 switches MUST succeed with monotonic IDs!
	prevID := beforeID
	for _, part := range []string{"p-2", "p-3", "p-0"} {
		rotCtx, rotCancel := context.WithTimeout(ctx, 2*time.Second)
		err := sub.UpdatePreferences(rotCtx, []string{part}, nil)
		rotCancel()
		if err != nil {
			t.Fatalf("post-timeout UpdatePreferences(%q) failed: %v", part, err)
		}
		if sub.ID() <= prevID {
			t.Fatalf("sub.ID() = %d not strictly greater than previous %d", sub.ID(), prevID)
		}
		prevID = sub.ID()
	}

	// Confirm the active subscription still delivers jobs after the timeout recovery.
	if err := sub.GrantCredits(ctx, 1); err != nil {
		t.Fatalf("post-timeout GrantCredits: %v", err)
	}
	if _, err := workClient.Create(ctx, CreateOptions{
		ID: flowType + "-post", Type: flowType, State: "queued", PartitionKey: "p-0",
	}); err != nil {
		t.Fatalf("seed post-timeout Flow: %v", err)
	}
	postBatch, err := sub.Next(ctx)
	if err != nil || len(postBatch) != 1 {
		t.Fatalf("post-timeout Next = (%+v, %v), want 1 job", postBatch, err)
	}
	if _, err := workClient.Complete(ctx, CompleteOptions{
		ID: postBatch[0].ID, LeaseToken: postBatch[0].LeaseToken, FencingToken: postBatch[0].FencingToken, PartitionKey: postBatch[0].PartitionKey,
	}); err != nil {
		t.Fatalf("complete post-timeout job: %v", err)
	}

	// Verify 0 leaked subscription slots on the server: 63 auxiliary 0-credit subscriptions
	// MUST open cleanly on the exact same connection (1 active + 63 auxiliary = 64 cap),
	// and a 64th auxiliary subscription MUST be refused.
	auxOpt := PushSubscriptionOptions{
		Claim: ClaimDueOptions{
			Type:         flowType,
			Worker:       "timeout-aux",
			PartitionKey: "ANY",
			LeaseMS:      30_000,
		},
		InitialCredits: 0,
		MaxBatch:       1,
	}
	aux := make([]*FlowPushSubscription, 0, 63)
	defer func() {
		for _, a := range aux {
			if a != nil {
				_ = a.Close(context.Background())
			}
		}
	}()
	for i := range 63 {
		a, err := client.OpenPushSubscription(ctx, auxOpt)
		if err != nil {
			t.Fatalf("open auxiliary push subscription %d/63 after timeout (leaked slot?): %v", i+1, err)
		}
		aux = append(aux, a)
	}
	if extra, err := client.OpenPushSubscription(ctx, auxOpt); err == nil {
		_ = extra.Close(context.Background())
		t.Fatal("expected 65th push subscription on the same connection to be refused")
	}
	t.Logf("timeout cleanup verified: beforeID=%d finalID=%d auxOpened=%d", beforeID, prevID, len(aux))
}

func waitForProcessStopped(pid int) {
	if runtime.GOOS == "linux" {
		deadline := time.Now().Add(time.Second)
		statPath := fmt.Sprintf("/proc/%d/stat", pid)
		for time.Now().Before(deadline) {
			raw, err := os.ReadFile(statPath)
			if err != nil {
				break
			}
			line := string(raw)
			if idx := strings.LastIndexByte(line, ')'); idx >= 0 && idx+2 < len(line) && line[idx+2] == 'T' {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	time.Sleep(50 * time.Millisecond)
}
