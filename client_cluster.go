package ferricstore

import (
	"context"
	"errors"
	"fmt"
)

// ClusterHealth reports each shard under the name "shard_0" and so on, with its
// "status", "role", "keys" and "memory_bytes". Use it in a health check: every
// status should be "ok". Legacy command, kept for compatibility: ferricstore2
// does not support it.
//
//	health, err := client.ClusterHealth(ctx)
//	if err != nil {
//		return err
//	}
//	for shard, state := range health {
//		fmt.Println(shard, state.(map[string]any)["status"])
//	}
func (c *Client) ClusterHealth(ctx context.Context) (map[string]any, error) {
	value, err := c.typedReply(ctx, "CLUSTER.HEALTH")
	if err != nil {
		return nil, err
	}
	return clusterHealthResponse(value)
}

// ClusterStats returns how many keys and bytes each shard holds, with the
// totals "total_keys" and "total_memory_bytes". Legacy command, kept for
// compatibility: ferricstore2 does not support it.
//
//	stats, err := client.ClusterStats(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Println(stats["total_keys"], "keys")
func (c *Client) ClusterStats(ctx context.Context) (map[string]any, error) {
	value, err := c.typedReply(ctx, "CLUSTER.STATS")
	if err != nil {
		return nil, err
	}
	return clusterStatsResponse(value)
}

// ClusterKeySlot returns the hash slot of a key, 0 to 1023. Two keys work
// together in one atomic command only when their slots are equal; a common tag
// in braces makes them so. Legacy command, kept for compatibility: ferricstore2
// does not support it.
//
//	items, _ := client.ClusterKeySlot(ctx, "{order:1001}:items")
//	total, _ := client.ClusterKeySlot(ctx, "{order:1001}:total")
//	fmt.Println(items == total) // true
func (c *Client) ClusterKeySlot(ctx context.Context, key string) (int64, error) {
	value, err := c.typedReply(ctx, "CLUSTER.KEYSLOT", key)
	slot, err := responseInt64(value, err)
	if err != nil {
		return 0, err
	}
	if slot < 0 || slot >= routeSlotCount {
		return 0, fmt.Errorf("CLUSTER.KEYSLOT returned out-of-range slot %d", slot)
	}
	return slot, nil
}

// ClusterSlots returns which slots each shard has, as a list of [first slot,
// last slot, shard]. Legacy command, kept for compatibility: ferricstore2 does
// not support it.
//
//	slots, err := client.ClusterSlots(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Println(slots) // [[0 511 0] [512 1023 1]]
func (c *Client) ClusterSlots(ctx context.Context) (any, error) {
	value, err := c.typedReply(ctx, "CLUSTER.SLOTS")
	if err := validateClusterSlotsResponse(value, err); err != nil {
		return nil, err
	}
	return value, nil
}

// ClusterStatus describes the cluster as the asked node sees it: "node",
// "role", "mode", "connected_nodes" and the leader of each shard. Legacy
// command, kept for compatibility: ferricstore2 does not support it.
//
//	status, err := client.ClusterStatus(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Println(status["node"], status["connected_nodes"])
func (c *Client) ClusterStatus(ctx context.Context) (map[string]any, error) {
	value, err := c.typedReply(ctx, "CLUSTER.STATUS")
	if err != nil {
		return nil, err
	}
	return clusterStatusResponse(value)
}

// ClusterRole returns the role of the asked node, such as "voter" or "replica",
// as bytes.
//
//	role, err := client.ClusterRole(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Printf("%s\n", role)
func (c *Client) ClusterRole(ctx context.Context) (any, error) {
	value, err := c.typedReply(ctx, "CLUSTER.ROLE")
	if err := validateClusterRoleResponse(value, err); err != nil {
		return nil, err
	}
	return value, nil
}

// ClusterJoin adds a node to the cluster of the asked server. node is its full
// name, such as "ferricstore@node-2", and it must already run and be reachable.
// With replace the new node throws away the data it has; without it a node that
// has data is refused. Legacy command, kept for compatibility: ferricstore2
// does not support it.
//
//	joined, err := client.ClusterJoin(ctx, "ferricstore@node-4", false)
//	if err != nil {
//		return err
//	}
//	fmt.Println("joined:", joined)
func (c *Client) ClusterJoin(ctx context.Context, node string, replace bool) (bool, error) {
	if err := validateRequiredText("cluster node", node); err != nil {
		return false, err
	}
	args := []any{"CLUSTER.JOIN", node}
	if replace {
		args = append(args, "REPLACE")
	}
	value, err := c.typedReply(ctx, args...)
	return responseOK(value, err)
}

// ClusterLeave takes the asked node out of its cluster, for good. Connect to
// the node that should leave, and check first that the remaining nodes still
// form a majority. Legacy command, kept for compatibility: ferricstore2 does
// not support it.
//
//	left, err := client.ClusterLeave(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Println("out of the cluster:", left)
func (c *Client) ClusterLeave(ctx context.Context) (bool, error) {
	value, err := c.typedReply(ctx, "CLUSTER.LEAVE")
	return responseOK(value, err)
}

// ClusterFailover moves the leadership of one shard to another node, for
// example to free a node before maintenance. Shards count from 0. Legacy
// command, kept for compatibility: ferricstore2 does not support it.
//
//	for shard := range 4 {
//		if _, err := client.ClusterFailover(ctx, shard, "ferricstore@node-2"); err != nil {
//			return fmt.Errorf("move shard %d: %w", shard, err)
//		}
//	}
func (c *Client) ClusterFailover(ctx context.Context, shardIndex int, targetNode string) (bool, error) {
	if shardIndex < 0 {
		return false, errors.New("cluster shard index must be non-negative")
	}
	if err := validateRequiredText("cluster target node", targetNode); err != nil {
		return false, err
	}
	value, err := c.typedReply(ctx, "CLUSTER.FAILOVER", shardIndex, targetNode)
	return responseOK(value, err)
}

// ClusterPromote gives a node that only copies data a vote, for all shards. Do
// it when the node replaces one that is gone. Legacy command, kept for
// compatibility: ferricstore2 does not support it.
//
//	_, err := client.ClusterPromote(ctx, "ferricstore@node-4")
func (c *Client) ClusterPromote(ctx context.Context, node string) (bool, error) {
	if err := validateRequiredText("cluster node", node); err != nil {
		return false, err
	}
	value, err := c.typedReply(ctx, "CLUSTER.PROMOTE", node)
	return responseOK(value, err)
}

// ClusterDemote takes the vote of a node away, for all shards; the node goes on
// copying data. Do it before you remove the node. Legacy command, kept for
// compatibility: ferricstore2 does not support it.
//
//	_, err := client.ClusterDemote(ctx, "ferricstore@node-1")
func (c *Client) ClusterDemote(ctx context.Context, node string) (bool, error) {
	if err := validateRequiredText("cluster node", node); err != nil {
		return false, err
	}
	value, err := c.typedReply(ctx, "CLUSTER.DEMOTE", node)
	return responseOK(value, err)
}

// FerricStoreConfig reads and changes the settings of one key prefix, above all
// "window_ms": how long the server collects writes before it saves them
// together. A longer window gives more throughput, and each write waits longer.
// The arguments are GET, GET prefix, SET prefix name value, or RESET prefix.
//
//	// Collect writes to cache:* for 5 ms.
//	_, err := client.FerricStoreConfig(ctx, "SET", "cache", "window_ms", 5)
//
// Legacy command, kept for compatibility: ferricstore2 does not support it.
func (c *Client) FerricStoreConfig(ctx context.Context, args ...any) (any, error) {
	command := append([]any{"FERRICSTORE.CONFIG"}, args...)
	return c.typedReply(ctx, command...)
}

// FerricStoreHotness tells how many reads came from memory ("hot_reads") and
// how many from disk ("cold_reads"), in all and for the key prefixes read most.
// Pass "TOP", n for the number of prefixes, 10 by default; "WINDOW", seconds is
// accepted and has no effect on the server today. Legacy command, kept for
// compatibility: ferricstore2 does not support it.
//
//	hotness, err := client.FerricStoreHotness(ctx, "TOP", 5)
//	if err != nil {
//		return err
//	}
//	fmt.Println(hotness["hot_read_pct"], hotness["prefixes"])
func (c *Client) FerricStoreHotness(ctx context.Context, args ...any) (map[string]any, error) {
	if err := validateHotnessArgs(args); err != nil {
		return nil, err
	}
	command := append([]any{"FERRICSTORE.HOTNESS"}, args...)
	value, err := c.typedReply(ctx, command...)
	if err != nil {
		return nil, err
	}
	return hotnessResponse(value)
}

// FerricStoreMetrics returns the metrics as a map from name to value. It takes
// no arguments.
//
//	metrics, err := client.FerricStoreMetrics(ctx)
//
// Deprecated: use [Client.FerricStoreMetricsText]. The map loses labels and
// repeated series.
func (c *Client) FerricStoreMetrics(ctx context.Context, args ...any) (map[string]any, error) {
	if err := validateMetricsArgs(args); err != nil {
		return nil, err
	}
	command := append([]any{"FERRICSTORE.METRICS"}, args...)
	value, err := c.typedReply(ctx, command...)
	if err != nil {
		return nil, err
	}
	return metricsMapResponse(value)
}

// FerricStoreMetricsText returns the metrics of the server in the text format
// of Prometheus, unchanged. Serve it from your own process when Prometheus
// cannot reach the server. It takes no arguments. Legacy command, kept for
// compatibility: ferricstore2 does not support it. Read the metrics of
// ferricstore2 from its HTTP endpoint.
//
//	http.HandleFunc("/ferricstore-metrics", func(w http.ResponseWriter, r *http.Request) {
//		text, err := client.FerricStoreMetricsText(r.Context())
//		if err != nil {
//			http.Error(w, "FerricStore does not answer", http.StatusBadGateway)
//			return
//		}
//		_, _ = io.WriteString(w, text)
//	})
func (c *Client) FerricStoreMetricsText(ctx context.Context, args ...any) (string, error) {
	if err := validateMetricsArgs(args); err != nil {
		return "", err
	}
	command := append([]any{"FERRICSTORE.METRICS"}, args...)
	value, err := c.typedReply(ctx, command...)
	return responseString(value, err)
}

// FerricStoreBlobGC deletes the files of large values that nothing refers to
// any more. The server does this by itself; call it to get disk space back now.
// It takes no arguments and returns pairs such as "deleted_files" and
// "deleted_bytes". Legacy command, kept for compatibility: ferricstore2 does
// not support it.
//
//	report, err := client.FerricStoreBlobGC(ctx)
//	if err != nil {
//		return err
//	}
//	fmt.Printf("%s: %d\n", report.([]any)[0], report.([]any)[1]) // deleted_files: 0
func (c *Client) FerricStoreBlobGC(ctx context.Context, args ...any) (any, error) {
	command := append([]any{"FERRICSTORE.BLOBGC"}, args...)
	return c.typedReply(ctx, command...)
}
