package ferricstore

import (
	"context"
	"fmt"
	"slices"
)

// ChildResultsOptions says which group of children [Client.ChildResults] reads.
//
//	parcels, err := client.ChildResults(ctx, "order-1042", ferricstore.ChildResultsOptions{
//		PartitionKey: "tenant-a",
//		GroupID:      "parcels",
//	})
type ChildResultsOptions struct {
	// PartitionKey is the partition of the parent.
	PartitionKey string
	// GroupID is the name the group was started with; empty means "default".
	GroupID string
	// MaxBytes leaves out a result or error that is larger than this; a map
	// with its "ref" and "value_size" takes its place. nil means 65,536.
	MaxBytes *int64
}

// ChildResult is one child of a group: its status and, once it has ended, its
// result or error.
type ChildResult struct {
	// ID is the name of the child.
	ID string
	// PartitionKey is the partition of the child, for [Client.Get].
	PartitionKey string
	// Status is "running", "completed", "failed", or "cancelled".
	Status string
	// Result is what the child completed with, decoded by the client's [Codec].
	Result any
	// Error is why the child failed or was cancelled, decoded by the client's
	// [Codec].
	Error any
}

// ChildGroupSummary counts the children of a group by how they ended. Those
// that are in no count still run.
type ChildGroupSummary struct {
	// Total is the number of children in the group.
	Total int64
	// Completed is how many children have completed.
	Completed int64
	// Failed is how many children have failed.
	Failed int64
	// Cancelled is how many children were cancelled.
	Cancelled int64
}

// ChildGroupResults is a group of children with what each brought back, ordered
// by the ids of the children.
type ChildGroupResults struct {
	// GroupID is the name the group was started with.
	GroupID string
	// Wait is "all", "any", or "none".
	Wait string
	// Resolved is "success" or "failure" once the group resolved, and empty
	// while it waits.
	Resolved string
	// Summary counts the children by how they ended.
	Summary ChildGroupSummary
	// Children are the children in the order of their ids.
	Children []ChildResult
}

var childResultStatuses = []string{"running", "completed", "failed", "cancelled"}

// ChildResults reads what the children of a Flow brought back, in two requests
// however many there are. It returns nil and no error when the parent or the
// group does not exist. In a workflow handler, [WorkflowContext.ChildResults]
// knows the parent by itself.
//
//	parcels, err := client.ChildResults(ctx, "order-1042", ferricstore.ChildResultsOptions{
//		PartitionKey: "tenant-a", GroupID: "parcels",
//	})
//	if err != nil || parcels == nil {
//		return err
//	}
//	for _, child := range parcels.Children {
//		fmt.Println(child.ID, child.Status, child.Result)
//	}
func (c *Client) ChildResults(ctx context.Context, parentID string, opt ChildResultsOptions) (*ChildGroupResults, error) {
	if err := validateFlowGet(parentID, nil); err != nil {
		return nil, err
	}
	groupID := opt.GroupID
	if groupID == "" {
		groupID = "default"
	}
	args := []any{"FLOW.GET", parentID}
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	value, err := c.typedReply(ctx, args...)
	if err != nil || value == nil || isOK(value) {
		return nil, err
	}
	record, err := nativeMap(value)
	if err != nil {
		return nil, err
	}
	group, err := childGroupField(record["child_groups"], groupID)
	if err != nil || group == nil {
		return nil, err
	}
	results, err := readChildGroup(groupID, group)
	if err != nil {
		return nil, err
	}
	return results, c.readChildValues(ctx, group, results, opt.MaxBytes)
}

func readChildGroup(groupID string, group map[string]any) (*ChildGroupResults, error) {
	wait := asString(group["wait"])
	if !slices.Contains([]string{"all", "any", "none"}, wait) {
		return nil, fmt.Errorf("FLOW.GET child group returned unknown wait %q", wait)
	}
	resolved := asString(group["resolved"])
	if resolved != "" && resolved != "success" && resolved != "failure" {
		return nil, fmt.Errorf("FLOW.GET child group returned unknown resolution %q", resolved)
	}
	summary, err := childGroupSummary(group["summary"])
	if err != nil {
		return nil, err
	}
	statuses, err := childGroupMap(group["children"], "children")
	if err != nil {
		return nil, err
	}
	partitions, err := childGroupMap(group["child_partitions"], "child partitions")
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(statuses))
	for id := range statuses {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	children := make([]ChildResult, 0, len(ids))
	for _, id := range ids {
		status := asString(statuses[id])
		if !slices.Contains(childResultStatuses, status) {
			return nil, fmt.Errorf("FLOW.GET child group returned unknown child status %q", status)
		}
		children = append(children, ChildResult{ID: id, PartitionKey: asString(partitions[id]), Status: status})
	}
	return &ChildGroupResults{GroupID: groupID, Wait: wait, Resolved: resolved, Summary: summary, Children: children}, nil
}

// readChildValues fills each terminal child's Result or Error from its stored
// value reference.
func (c *Client) readChildValues(ctx context.Context, group map[string]any, results *ChildGroupResults, maxBytes *int64) error {
	terminal, err := childGroupMap(group["results"], "results")
	if err != nil {
		return err
	}
	var refs []string
	var targets []*any
	for index := range results.Children {
		child := &results.Children[index]
		if terminal[child.ID] == nil {
			continue
		}
		entry, err := childGroupMap(terminal[child.ID], "result")
		if err != nil {
			return err
		}
		for _, target := range []struct {
			field string
			value *any
		}{{field: "result_ref", value: &child.Result}, {field: "error_ref", value: &child.Error}} {
			if ref := asString(entry[target.field]); ref != "" {
				refs = append(refs, ref)
				targets = append(targets, target.value)
			}
		}
	}
	values, err := c.ValueMGet(ctx, refs, maxBytes)
	if err != nil {
		return err
	}
	for index, value := range values {
		*targets[index] = value
	}
	return nil
}

func childGroupField(groups any, groupID string) (map[string]any, error) {
	if groups == nil {
		return nil, nil
	}
	byID, err := childGroupMap(groups, "child groups")
	if err != nil || byID[groupID] == nil {
		return nil, err
	}
	return childGroupMap(byID[groupID], "child group")
}

func childGroupMap(value any, what string) (map[string]any, error) {
	if value == nil {
		return map[string]any{}, nil
	}
	mapped, err := nativeMap(value)
	if err != nil {
		return nil, fmt.Errorf("FLOW.GET %s returned an unexpected response: %w", what, err)
	}
	return mapped, nil
}

func childGroupSummary(value any) (ChildGroupSummary, error) {
	counts, err := childGroupMap(value, "child group summary")
	if err != nil {
		return ChildGroupSummary{}, err
	}
	summary := ChildGroupSummary{
		Total:     asInt64(counts["total"]),
		Completed: asInt64(counts["completed"]),
		Failed:    asInt64(counts["failed"]),
		Cancelled: asInt64(counts["cancelled"]),
	}
	if summary.Total < 0 || summary.Completed < 0 || summary.Failed < 0 || summary.Cancelled < 0 {
		return ChildGroupSummary{}, fmt.Errorf("FLOW.GET child group returned a negative count: %+v", summary)
	}
	return summary, nil
}
