//go:build integration

package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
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

func signalClusterNode(t *testing.T, node string, pid int, sig syscall.Signal) {
	t.Helper()
	if err := syscall.Kill(pid, sig); err != nil {
		t.Fatalf("signal %s (%d) with %v: %v", node, pid, sig, err)
	}
}
