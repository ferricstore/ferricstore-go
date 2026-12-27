//go:build integration

package ferricstore

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func clusterURLs(t *testing.T) []string {
	t.Helper()
	return requiredClusterList(t, "FERRICSTORE_CLUSTER_URLS")
}

func clusterNodes(t *testing.T) []string {
	t.Helper()
	return requiredClusterList(t, "FERRICSTORE_CLUSTER_NODES")
}

func clusterNodePIDs(t *testing.T) map[string]int {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv("FERRICSTORE_CLUSTER_NODE_PIDS"))
	if raw == "" {
		t.Fatal("FERRICSTORE_CLUSTER_NODE_PIDS is required")
	}
	pids := make(map[string]int)
	for _, entry := range strings.Split(raw, ",") {
		name, rawPID, ok := strings.Cut(strings.TrimSpace(entry), "=")
		if !ok || name == "" || rawPID == "" {
			t.Fatalf("invalid FERRICSTORE_CLUSTER_NODE_PIDS entry %q", entry)
		}
		pid, err := strconv.Atoi(rawPID)
		if err != nil || pid <= 0 {
			t.Fatalf("invalid PID in FERRICSTORE_CLUSTER_NODE_PIDS entry %q: %v", entry, err)
		}
		pids[name] = pid
	}
	if len(pids) < 3 {
		t.Fatalf("FERRICSTORE_CLUSTER_NODE_PIDS requires at least three nodes, got %q", raw)
	}
	return pids
}

func requiredClusterList(t *testing.T, name string) []string {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		t.Fatalf("%s is required", name)
	}
	parts := strings.Split(raw, ",")
	values := make([]string, 0, len(parts))
	for _, part := range parts {
		if value := strings.TrimSpace(part); value != "" {
			values = append(values, value)
		}
	}
	if len(values) < 3 {
		t.Fatalf("%s requires at least three values, got %q", name, raw)
	}
	return values
}

func newClusterTopology(t *testing.T, urls []string, crossShard CrossShardWritePolicy) *TopologyNativeExecutor {
	t.Helper()
	exec, err := NewTopologyNativeExecutor(
		urls,
		WithTopologyEndpointPolicy(EndpointPolicyNone),
		WithTopologyWarmConnections(true),
		WithTopologyCrossShardWritePolicy(crossShard),
		WithTopologyNativeOptions(
			WithNativeTimeout(2*time.Second),
			WithNativeHeartbeat(0, 0),
			WithNativeReconnect(0),
		),
	)
	if err != nil {
		t.Fatal(err)
	}
	return exec
}

func clusterDirectClient(t *testing.T, rawURL string) *Client {
	t.Helper()
	client, err := NewClientFromURL(rawURL, WithNativeOptions(
		WithNativeTimeout(2*time.Second),
		WithNativeHeartbeat(0, 0),
		WithNativeReconnect(0),
	))
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func clusterFlowPartitionsByShard(t *testing.T, exec *TopologyNativeExecutor, count int) map[int]string {
	t.Helper()
	partitions := make(map[int]string, count)
	for index := 0; index < 1_000_000 && len(partitions) < count; index++ {
		partition := fmt.Sprintf("go-sdk:cluster:partition:%d", index)
		key, ok := flowLogicalPartitionRoutingKey(partition)
		if !ok {
			t.Fatalf("failed to hash partition %q", partition)
		}
		route, err := exec.Route(key)
		if err != nil {
			t.Fatal(err)
		}
		if route.Shard >= 0 && route.Shard < count {
			partitions[route.Shard] = partition
		}
	}
	if len(partitions) < count {
		t.Fatalf("found Flow partitions for %d of %d shards", len(partitions), count)
	}
	return partitions
}

func waitForCluster(t *testing.T, timeout time.Duration, check func(context.Context) error) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		lastErr = check(ctx)
		cancel()
		if lastErr == nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("cluster did not converge within %s: %v", timeout, lastErr)
}
