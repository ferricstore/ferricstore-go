package ferricstore

import (
	"context"
	"slices"
)

// SpawnChildren starts a group of children for a Flow and parks the parent
// until they end; the server counts them and moves the parent on. Creating the
// children and parking the parent is one write: all of it happens, or none. In
// a workflow handler return [WaitForChildren] instead.
//
//	_, err := client.SpawnChildren(ctx, ferricstore.SpawnChildrenOptions{
//		ID: job.ID, PartitionKey: job.PartitionKey,
//		LeaseToken: job.LeaseToken, FencingToken: &job.FencingToken,
//		GroupID: "parcels", WaitState: "packing", Success: "packed", Failure: "needs_help",
//		Children: []ferricstore.ChildSpec{
//			{ID: job.ID + ":parcel-1", Type: "parcel", Payload: "3 books"},
//			{ID: job.ID + ":parcel-2", Type: "parcel", Payload: "1 lamp"},
//		},
//	})
//
// The parent then goes on in the state "packed", where [Client.ChildResults]
// reads what the children brought back. Starting the same group with other
// children gives "ERR flow child group idempotency conflict".
func (c *Client) SpawnChildren(ctx context.Context, opt SpawnChildrenOptions) (any, error) {
	opt = normalizeSpawnChildrenOptions(opt)
	if err := validateSpawnChildrenOptions(opt); err != nil {
		return nil, markLocalOutcomeError(err)
	}
	args := []any{"FLOW.SPAWN_CHILDREN", opt.ID, "GROUP", opt.GroupID, "WAIT", opt.Wait}
	appendTime(&args, "NOW", opt.NowMS)
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	appendOpt(&args, "LEASE_TOKEN", opt.LeaseToken)
	appendInt64Ptr(&args, "FENCING", opt.FencingToken)
	appendOpt(&args, "WAIT_STATE", opt.WaitState)
	appendOpt(&args, "SUCCESS", opt.Success)
	appendOpt(&args, "FAILURE", opt.Failure)
	appendOpt(&args, "FROM_STATE", opt.FromState)
	appendOpt(&args, "ON_CHILD_FAILED", opt.OnChildFailed)
	appendOpt(&args, "ON_PARENT_CLOSED", opt.OnParentClosed)
	if err := appendFlowMaxActiveMS(&args, opt.MaxActiveMS); err != nil {
		return nil, markLocalOutcomeError(err)
	}
	mixed := anyChildPartition(opt.Children)
	mappedChildren := anyChildMaxActive(opt.Children) ||
		anyChildAttributes(opt.Children) || anyChildStateMeta(opt.Children) ||
		slices.ContainsFunc(opt.Children, func(child ChildSpec) bool { return child.State != "" })
	extended := anyChildValues(opt.Children)
	if mappedChildren {
		args = append(args, "ITEMS_MAPS", len(opt.Children))
		for _, child := range opt.Children {
			mapped, err := c.childItemMap(child, opt)
			if err != nil {
				return nil, err
			}
			args = append(args, mapped)
		}
	} else if extended {
		args = append(args, "ITEMS_EXT", len(opt.Children))
		for _, child := range opt.Children {
			partition := child.PartitionKey
			if partition == "" {
				if mixed {
					partition = opt.PartitionKey
				} else {
					partition = "-"
				}
			}
			encoded, err := c.encode(child.Payload)
			if err != nil {
				return nil, err
			}
			args = append(args, child.ID, partition, child.Type, encoded)
			if err := c.appendNamedCounts(&args, mergeValues(opt.Values, child.Values), mergeRefs(opt.ValueRefs, child.ValueRefs)); err != nil {
				return nil, err
			}
		}
	} else {
		if err := c.appendNamedValues(&args, NamedValues{Values: opt.Values, ValueRefs: opt.ValueRefs}); err != nil {
			return nil, err
		}
		args = append(args, "ITEMS")
		if mixed {
			args = append(args, "MIXED")
		}
		for _, child := range opt.Children {
			encoded, err := c.encode(child.Payload)
			if err != nil {
				return nil, err
			}
			if mixed {
				partition := child.PartitionKey
				if partition == "" {
					partition = opt.PartitionKey
				}
				args = append(args, child.ID, partition, child.Type, encoded)
			} else {
				args = append(args, child.ID, child.Type, encoded)
			}
		}
	}
	return c.typedReply(ctx, args...)
}
