//go:build integration

package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestIntegrationClusterReady(t *testing.T) {
	if os.Getenv("FERRICSTORE_CLUSTER_READY") != "1" {
		t.Skip("cluster readiness is run by scripts/integration-cluster.sh")
	}
	urls, nodes := clusterURLs(t), clusterNodes(t)
	for _, rawURL := range urls {
		client := clusterDirectClient(t, rawURL)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		pong, err := client.Ping(ctx)
		if err == nil && pong != "PONG" {
			err = fmt.Errorf("unexpected PING reply %q", pong)
		}
		var role any
		if err == nil {
			role, err = client.ClusterRole(ctx)
		}
		cancel()
		client.Close()
		if err != nil {
			t.Fatalf("node %s readiness failed: %v", rawURL, err)
		}
		if asString(role) != "voter" {
			t.Fatalf("node %s CLUSTER.ROLE = %#v, want voter", rawURL, role)
		}
	}

	topology := newClusterTopology(t, urls, CrossShardWriteReject)
	defer topology.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err := topology.RefreshTopology(ctx)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	topology.mu.Lock()
	shardCount := topology.topology.ShardCount
	topology.mu.Unlock()
	if shardCount < 3 {
		t.Fatalf("cluster exposes only %d shards", shardCount)
	}
	route, err := topology.Route("cluster-ready")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(nodes, route.LeaderNode) {
		t.Fatalf("cluster leader %q is not in %v", route.LeaderNode, nodes)
	}
}

func TestIntegrationClusterTopologyRoutingAndFailover(t *testing.T) {
	if os.Getenv("FERRICSTORE_CLUSTER_TEST") != "1" {
		t.Skip("cluster integration is run by scripts/integration-cluster.sh")
	}
	urls, nodes, pids := clusterURLs(t), clusterNodes(t), clusterNodePIDs(t)

	// Start with reversed URLs so topology discovery also exercises connecting via followers.
	seedURLs := []string{urls[2], urls[1], urls[0]}
	topology := newClusterTopology(t, seedURLs, CrossShardWriteReject)
	defer topology.Close()
	waitForCluster(t, 10*time.Second, topology.RefreshTopology)

	topology.mu.Lock()
	shardCount := topology.topology.ShardCount
	topology.mu.Unlock()
	partitions := clusterFlowPartitionsByShard(t, topology, shardCount)

	initialRoute, err := topology.Route("cluster-leader")
	if err != nil {
		t.Fatal(err)
	}
	initialLeader := initialRoute.LeaderNode
	if !slices.Contains(nodes, initialLeader) {
		t.Fatalf("initial leader %q not in %v", initialLeader, nodes)
	}

	client := NewClientWithExecutor(topology, WithCodec(JSONCodec{}))
	runID := integrationSuffix("cluster")
	flowType := "go-sdk-cluster-" + runID
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	flowIDs := make([]string, shardCount)
	for shard := 0; shard < shardCount; shard++ {
		flowIDs[shard] = fmt.Sprintf("go-sdk:cluster:%s:shard-%d", runID, shard)
		if _, err := client.Create(ctx, CreateOptions{
			ID:           flowIDs[shard],
			Type:         flowType,
			State:        "queued",
			PartitionKey: partitions[shard],
			Payload:      map[string]any{"shard": shard},
			Idempotent:   Bool(true),
		}); err != nil {
			t.Fatalf("FLOW.CREATE shard %d: %v", shard, err)
		}
	}

	pipelineCommands := make([][]any, 0, shardCount)
	for shard := 0; shard < shardCount; shard++ {
		pipelineCommands = append(pipelineCommands, []any{"FLOW.GET", flowIDs[shard], "PARTITION", partitions[shard]})
	}
	pipelineResults, err := client.Pipeline(ctx, pipelineCommands)
	if err != nil {
		t.Fatalf("cross-shard Flow pipeline failed: %v", err)
	}
	if len(pipelineResults) != shardCount {
		t.Fatalf("cross-shard Flow pipeline returned %d results, want %d", len(pipelineResults), shardCount)
	}

	// Pause a follower and verify quorum stays healthy for Flow writes and reads.
	var follower string
	for _, node := range nodes {
		if node != initialLeader {
			follower = node
			break
		}
	}
	signalClusterNode(t, follower, pids[follower], syscall.SIGSTOP)
	quorumID := "go-sdk:cluster:" + runID + ":quorum"
	if _, err := client.Create(ctx, CreateOptions{
		ID:           quorumID,
		Type:         flowType,
		State:        "queued",
		PartitionKey: partitions[0],
		Payload:      map[string]any{"phase": "quorum-with-paused-follower"},
		Idempotent:   Bool(true),
	}); err != nil {
		signalClusterNode(t, follower, pids[follower], syscall.SIGCONT)
		t.Fatalf("Flow write failed with one paused follower: %v", err)
	}
	signalClusterNode(t, follower, pids[follower], syscall.SIGCONT)

	// Kill the current leader and verify Raft failover + topology recovery.
	signalClusterNode(t, initialLeader, pids[initialLeader], syscall.SIGKILL)

	var newLeader string
	waitForCluster(t, 30*time.Second, func(pollCtx context.Context) error {
		if err := topology.RefreshTopology(pollCtx); err != nil {
			return err
		}
		route, err := topology.Route("cluster-leader")
		if err != nil {
			return err
		}
		if route.LeaderNode == "" || route.LeaderNode == initialLeader {
			return errors.New("failed leader still reported by SHARDS")
		}
		newLeader = route.LeaderNode
		return nil
	})
	if !slices.Contains(nodes, newLeader) || newLeader == initialLeader {
		t.Fatalf("unexpected new leader %q (old leader %q)", newLeader, initialLeader)
	}

	// Verify previously committed Flows survived failover on the new leader.
	for shard := 0; shard < shardCount; shard++ {
		record, err := client.Get(ctx, flowIDs[shard], partitions[shard], nil)
		if err != nil || record == nil || record.State != "queued" {
			t.Fatalf("post-failover FLOW.GET shard %d = %#v, %v", shard, record, err)
		}
	}

	// Create, claim, and complete a Flow on the newly elected leader.
	failoverID := "go-sdk:cluster:" + runID + ":after-failover"
	failoverPartition := partitions[1]
	waitForCluster(t, 15*time.Second, func(writeCtx context.Context) error {
		_, err := client.Create(writeCtx, CreateOptions{
			ID:           failoverID,
			Type:         flowType,
			State:        "queued",
			PartitionKey: failoverPartition,
			Payload:      map[string]any{"leader": newLeader},
			Idempotent:   Bool(true),
		})
		return err
	})
	jobs := must[[]ClaimedItem](t)(client.ClaimJobs(ctx, ClaimDueOptions{
		Type:         flowType,
		State:        "queued",
		Worker:       "go-sdk-cluster-worker",
		PartitionKey: failoverPartition,
		LeaseMS:      30_000,
		Limit:        10,
	}))
	var claimed *ClaimedItem
	for index := range jobs {
		if jobs[index].ID == failoverID {
			claimed = &jobs[index]
			break
		}
	}
	if claimed == nil {
		t.Fatalf("post-failover claim did not return %s: %#v", failoverID, jobs)
	}
	_ = must[*FlowRecord](t)(client.Complete(ctx, CompleteOptions{
		ID:           claimed.ID,
		LeaseToken:   claimed.LeaseToken,
		FencingToken: claimed.FencingToken,
		PartitionKey: claimed.PartitionKey,
		Result:       map[string]any{"recovered": true},
	}))
	completed := must[*FlowRecord](t)(client.Get(ctx, failoverID, failoverPartition, nil))
	if completed == nil || completed.State != "completed" {
		t.Fatalf("post-failover completed Flow = %#v", completed)
	}
}

func TestIntegrationClusterTemporaryLoginsAndSelfRenewal(t *testing.T) {
	if os.Getenv("FERRICSTORE_CLUSTER_TEST") != "1" {
		t.Skip("cluster integration is run by scripts/integration-cluster.sh")
	}
	urls, nodes := clusterURLs(t), clusterNodes(t)
	topology := newClusterTopology(t, urls, CrossShardWriteReject)
	defer topology.Close()
	waitForCluster(t, 10*time.Second, topology.RefreshTopology)

	route, err := topology.Route("cluster-temp-login-probe")
	if err != nil {
		t.Fatal(err)
	}
	followerIdx := -1
	for idx, node := range nodes {
		if node != route.LeaderNode {
			followerIdx = idx
			break
		}
	}
	if followerIdx < 0 {
		t.Fatalf("could not identify a follower distinct from %q in %v", route.LeaderNode, nodes)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	// Exercise ACL ISSUE / ISSUED / RENEW / REVOKE directly on a follower node (ADR-064 Decision 7).
	follower := clusterDirectClient(t, urls[followerIdx])
	defer follower.Close()

	runID := integrationSuffix("cluster-tl")
	flowType := "cluster-tl-" + runID
	partition := "cluster:tl:" + runID

	probeLogin, err := follower.IssueTemporaryLogin(ctx, IssueTemporaryLoginOptions{
		TTLSeconds: 60,
		MaxSeconds: 120,
		Name:       "follower",
		Types:      []string{flowType},
		Rules:      []string{"~" + partition, "+@worker"},
	})
	if err != nil {
		t.Fatalf("follower IssueTemporaryLogin: %v", err)
	}
	listed, err := follower.ListTemporaryLogins(ctx, nil)
	if err != nil {
		t.Fatalf("follower ListTemporaryLogins: %v", err)
	}
	found := false
	for _, entry := range listed {
		if entry.Username == probeLogin.Username {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("follower ListTemporaryLogins did not include %q", probeLogin.Username)
	}
	if _, err := follower.RenewTemporaryLogin(ctx, probeLogin.Username, 90); err != nil {
		t.Fatalf("follower RenewTemporaryLogin: %v", err)
	}
	revoked, err := follower.RevokeTemporaryLogins(ctx, RevokeTemporaryLoginsOptions{Usernames: []string{probeLogin.Username}})
	if err != nil || revoked != 1 {
		t.Fatalf("follower RevokeTemporaryLogins = %d, %v; want 1", revoked, err)
	}

	// Issue a short-lived self-renewable login via the follower and run a TopologyClient QueueWorker
	// seeded with follower URLs first.
	workerLogin, err := follower.IssueTemporaryLogin(ctx, IssueTemporaryLoginOptions{
		TTLSeconds: 2,
		MaxSeconds: 6,
		Name:       "cw",
		Types:      []string{flowType},
		Rules:      []string{"~" + partition, "+@worker"},
	})
	if err != nil {
		t.Fatalf("follower IssueTemporaryLogin (worker): %v", err)
	}
	defer func() {
		_, _ = follower.RevokeTemporaryLogins(context.Background(), RevokeTemporaryLoginsOptions{Usernames: []string{workerLogin.Username}})
	}()

	// Put follower URLs first, leader last, with credentials embedded in seed URLs.
	orderedURLs := make([]string, 0, len(urls))
	for idx, raw := range urls {
		if idx != followerIdx {
			continue
		}
		orderedURLs = append(orderedURLs, withURLCredentials(t, raw, workerLogin.Username, workerLogin.Password))
	}
	for idx, raw := range urls {
		if idx == followerIdx {
			continue
		}
		orderedURLs = append(orderedURLs, withURLCredentials(t, raw, workerLogin.Username, workerLogin.Password))
	}

	workerClient, err := NewTopologyClientFromURLs(
		orderedURLs,
		WithTopologyEndpointPolicy(EndpointPolicyNone),
		WithTopologyNativeOptions(WithNativeTimeout(5*time.Second), WithNativeHeartbeat(0, 0)),
		WithTopologyClientOptions(WithCodec(JSONCodec{})),
	)
	if err != nil {
		t.Fatalf("NewTopologyClientFromURLs: %v", err)
	}
	defer workerClient.Close()

	adminClient := NewClientWithExecutor(topology, WithCodec(JSONCodec{}))
	var completed atomic.Int32
	expiringCh := make(chan LoginExpiringEvent, 1)
	handle := NewQueueClient(workerClient).Queue(flowType).Worker("cluster-w1", func(context.Context, FlowRecord) error {
		completed.Add(1)
		return nil
	}, WorkerOptions{
		PartitionKey: partition,
		OnLoginExpiring: func(ev LoginExpiringEvent) {
			select {
			case expiringCh <- ev:
			default:
			}
		},
	}).Start(ctx, 100*time.Millisecond)

	if _, err := adminClient.Create(ctx, CreateOptions{ID: "c1:" + runID, Type: flowType, PartitionKey: partition}); err != nil {
		handle.Stop()
		t.Fatal(err)
	}
	waitForIntegrationCondition(t, 5*time.Second, "cluster job 1", func() bool { return completed.Load() >= 1 })

	// Sleep 3s (past original 2s TTL!) and verify cluster worker self-renewed and handles job 2.
	time.Sleep(3 * time.Second)
	if _, err := adminClient.Create(ctx, CreateOptions{ID: "c2:" + runID, Type: flowType, PartitionKey: partition}); err != nil {
		handle.Stop()
		t.Fatal(err)
	}
	waitForIntegrationCondition(t, 5*time.Second, "cluster job 2 past TTL", func() bool { return completed.Load() >= 2 })

	select {
	case ev := <-expiringCh:
		if ev.Username != workerLogin.Username || ev.Reason != "max_lifetime_reached" {
			t.Fatalf("unexpected cluster LoginExpiringEvent: %+v", ev)
		}
	case <-time.After(15 * time.Second):
		handle.Stop()
		t.Fatal("timed out waiting for cluster worker OnLoginExpiring")
	}
	if _, err := handle.Join(); err != nil {
		t.Fatalf("cluster worker Join = %v, want nil", err)
	}
}

func withURLCredentials(t *testing.T, rawURL, username, password string) string {
	t.Helper()
	parsed, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	parsed.User = url.UserPassword(username, password)
	return strings.TrimRight(parsed.String(), "/")
}

func signalClusterNode(t *testing.T, node string, pid int, sig syscall.Signal) {
	t.Helper()
	if err := syscall.Kill(pid, sig); err != nil {
		t.Fatalf("signal %s (%d) with %v: %v", node, pid, sig, err)
	}
}
