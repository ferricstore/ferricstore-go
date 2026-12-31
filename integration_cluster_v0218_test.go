//go:build integration

package ferricstore

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

func TestIntegrationClusterV0218FollowerRouting(t *testing.T) {
	if os.Getenv("FERRICSTORE_CLUSTER_TEST") != "1" {
		t.Skip("cluster integration is run by scripts/integration-cluster.sh")
	}
	urls, nodes := clusterURLs(t), clusterNodes(t)
	probeTopology := newClusterTopology(t, urls, CrossShardWriteReject)
	defer probeTopology.Close()
	waitForCluster(t, 10*time.Second, probeTopology.RefreshTopology)

	route, err := probeTopology.Route("cluster-v0218-probe")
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
		t.Fatalf("could not find follower distinct from %q in %v", route.LeaderNode, nodes)
	}

	// Build a follower-first TopologyClient so every command starts with follower seeds.
	orderedURLs := make([]string, 0, len(urls))
	orderedURLs = append(orderedURLs, urls[followerIdx])
	for idx, raw := range urls {
		if idx != followerIdx {
			orderedURLs = append(orderedURLs, raw)
		}
	}
	clusterClient, err := NewTopologyClientFromURLs(
		orderedURLs,
		WithTopologyEndpointPolicy(EndpointPolicyNone),
		WithTopologyNativeOptions(WithNativeTimeout(5*time.Second), WithNativeHeartbeat(0, 0)),
		WithTopologyClientOptions(WithCodec(JSONCodec{})),
	)
	if err != nil {
		t.Fatalf("NewTopologyClientFromURLs: %v", err)
	}
	defer func() { _ = clusterClient.Close() }()

	followerDirect := clusterDirectClient(t, urls[followerIdx])
	defer followerDirect.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	runID := integrationSuffix("cluster-v0218")
	pool := "cluster-pool-" + runID
	keys := []string{"p1", "p2", "p3"}

	// Direct follower refuses leader-only worker heartbeat and archive status.
	if _, err := followerDirect.WorkerHeartbeat(ctx, WorkerHeartbeatOptions{
		Pool: pool, Worker: "direct-follower-w", PartitionKeys: keys, TTLMS: 10_000,
	}); err == nil {
		t.Fatal("direct follower unexpectedly accepted FLOW.WORKER_HEARTBEAT")
	}
	if _, err := followerDirect.ArchiveStatus(ctx, ArchiveStatusOptions{}); err == nil {
		t.Fatal("direct follower unexpectedly accepted FLOW.ARCHIVE.STATUS")
	}

	// Follower-seeded TopologyClient routes WorkerHeartbeat, ListWorkers, WorkerLeave to leader!
	hb, err := clusterClient.WorkerHeartbeat(ctx, WorkerHeartbeatOptions{
		Pool: pool, Worker: "cluster-w1", PartitionKeys: keys, TTLMS: 10_000,
	})
	if err != nil || hb.Workers != 1 || len(hb.AssignedPartitions) != len(keys) {
		t.Fatalf("cluster WorkerHeartbeat = (%+v, %v)", hb, err)
	}
	listed, err := clusterClient.ListWorkers(ctx, pool, ListWorkersOptions{Limit: 10})
	if err != nil || listed.Count != 1 {
		t.Fatalf("cluster ListWorkers = (%+v, %v)", listed, err)
	}
	if err := clusterClient.WorkerLeave(ctx, pool, "cluster-w1"); err != nil {
		t.Fatalf("cluster WorkerLeave = %v", err)
	}
	listedAfter, err := clusterClient.ListWorkers(ctx, pool, ListWorkersOptions{})
	if err != nil || listedAfter.Count != 0 {
		t.Fatalf("cluster ListWorkers after leave = (%+v, %v)", listedAfter, err)
	}

	// Follower-seeded TopologyClient routes ArchiveStatus to leader!
	status, err := clusterClient.ArchiveStatus(ctx, ArchiveStatusOptions{})
	if err != nil {
		t.Fatalf("cluster ArchiveStatus = %v", err)
	}
	if status.Configured {
		t.Fatalf("expected unconfigured archive in default cluster script, got %+v", status)
	}

	// Leader-routed ArchiveRestore / ArchiveErase reach the leader (getting "no archive", not follower reroute).
	for name, fn := range map[string]func() error{
		"ArchiveRestore": func() error {
			_, err := clusterClient.ArchiveRestore(ctx, "missing-"+runID, ArchiveRestoreOptions{PartitionKey: "acme"})
			return err
		},
		"ArchiveErase": func() error {
			_, err := clusterClient.ArchiveErase(ctx, "missing-"+runID, ArchiveEraseOptions{PartitionKey: "acme"})
			return err
		},
	} {
		err := fn()
		if err == nil || !strings.Contains(strings.ToLower(err.Error()), "no archive") {
			t.Fatalf("cluster %s = %v, want leader 'no archive' refusal", name, err)
		}
	}

	// Any-member ArchiveGet / ArchiveList work directly on follower as well (returning "no archive", not reroute).
	for name, fn := range map[string]func() error{
		"ArchiveGet": func() error {
			_, err := followerDirect.ArchiveGet(ctx, "missing-"+runID, ArchiveGetOptions{PartitionKey: "acme"})
			return err
		},
		"ArchiveList": func() error {
			_, err := followerDirect.ArchiveList(ctx, "invoice-"+runID, ArchiveListOptions{PartitionKey: "acme"})
			return err
		},
	} {
		err := fn()
		if err == nil || !strings.Contains(strings.ToLower(err.Error()), "no archive") {
			t.Fatalf("follower %s = %v, want member 'no archive' refusal", name, err)
		}
	}
}
