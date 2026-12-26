package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// WaitForChildrenOptions says how a Flow waits for its children. WaitState,
// Success and Failure are required. See [WaitForChildren].
//
//	wait := ferricstore.WaitForChildrenOptions{
//		GroupID:   "pages",
//		WaitState: "waiting_for_pages",
//		Success:   "bind",
//		Failure:   "needs_help",
//	}
type WaitForChildrenOptions struct {
	// GroupID names this set of children, for a Flow that starts several; empty
	// means "default".
	GroupID string
	// Wait is "all", the default, which goes on when every child has ended, or
	// "any", which goes on after the first.
	Wait string
	// WaitState is the state the parent waits in. No worker holds it there, so
	// waiting costs nothing. Give it no handler.
	WaitState string
	// Success is the state the parent goes to when the children are done.
	Success string
	// Failure is the state the parent goes to when a child fails, unless
	// OnChildFailed is "ignore".
	Failure string
	// OnChildFailed is "fail_parent", the default, which moves the parent to
	// Failure, or "ignore", which counts a failed child as ended.
	OnChildFailed string
	// OnParentClosed says what happens to the children when the parent ends
	// first: "cancel_children", the default, or "abandon_children", which lets
	// them go on.
	OnParentClosed string
	// MaxActiveMS ends each child as failed when it is older than this, in
	// milliseconds. nil uses the policy of its type.
	MaxActiveMS any
	// Values are named values that every child gets.
	Values map[string]any
	// ValueRefs are stored values that every child gets under these names, for
	// one large input that all share.
	ValueRefs map[string]string
}

// WaitForChildrenResult is the outcome that [WaitForChildren] returns: start
// these children, then wait for them.
type WaitForChildrenResult struct {
	// Children are the Flows to start.
	Children []ChildSpec
	WaitForChildrenOptions
}

func (WaitForChildrenResult) kind() string { return "wait_for_children" }

// WaitForChildren starts children and has the Flow wait for them, both in one
// step, so that a fast child cannot end before its parent waits. Return it from
// a handler. Use it when parts of the work can run at the same time: the pages
// of a book, the regions of a report.
//
//	workflow.State("split", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
//		var pages []ferricstore.ChildSpec
//		for n := range 3 {
//			pages = append(pages, ferricstore.ChildSpec{
//				ID: fmt.Sprintf("%s:page-%d", w.ID(), n), Type: "page", Payload: n,
//			})
//		}
//		return ferricstore.WaitForChildren(pages, ferricstore.WaitForChildrenOptions{
//			WaitState: "waiting_for_pages", Success: "bind", Failure: "needs_help",
//		}), nil
//	})
//
// Workers of the type "page" take the children in the state "queued". The parent
// then goes on in "bind", where [WorkflowContext.ChildResults] reads what they
// made.
func WaitForChildren(children []ChildSpec, opt WaitForChildrenOptions) WaitForChildrenResult {
	return WaitForChildrenResult{Children: slices.Clone(children), WaitForChildrenOptions: opt}
}

func (r WaitForChildrenResult) validate() error {
	if len(r.Children) == 0 {
		return errors.New("wait for children requires at least one child")
	}
	for _, field := range []struct{ name, value string }{
		{name: "WaitState", value: r.WaitState},
		{name: "Success", value: r.Success},
		{name: "Failure", value: r.Failure},
	} {
		if strings.TrimSpace(field.value) == "" {
			return fmt.Errorf("wait for children requires %s", field.name)
		}
	}
	switch canonicalAdminEnum(r.Wait) {
	case "", "all", "any":
		return nil
	default:
		return errors.New("wait for children Wait must be all or any")
	}
}

func (w *WorkflowWorker) applyWaitForChildren(ctx context.Context, job FlowRecord, value WaitForChildrenResult) error {
	if err := value.validate(); err != nil {
		return markLocalOutcomeError(err)
	}
	_, err := w.workflow.client.SpawnChildren(ctx, SpawnChildrenOptions{
		ID:             job.ID,
		Children:       value.Children,
		PartitionKey:   job.PartitionKey,
		LeaseToken:     job.LeaseToken,
		FencingToken:   Int64(job.FencingToken),
		GroupID:        value.GroupID,
		Wait:           value.Wait,
		WaitState:      value.WaitState,
		Success:        value.Success,
		Failure:        value.Failure,
		OnChildFailed:  value.OnChildFailed,
		OnParentClosed: value.OnParentClosed,
		MaxActiveMS:    value.MaxActiveMS,
		Values:         value.Values,
		ValueRefs:      value.ValueRefs,
	})
	return err
}

// ChildResults returns how the children of this Flow ended, with their results.
// An empty groupID means "default". A Flow that has no such group gives an
// error.
//
//	workflow.State("bind", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
//		pages, err := w.ChildResults(ctx, "")
//		if err != nil {
//			return nil, err
//		}
//		for id, page := range pages.Children {
//			fmt.Printf("%s: %s\n", id, page.Result)
//		}
//		return ferricstore.CompleteWith(len(pages.Children)), nil
//	})
func (c WorkflowContext) ChildResults(ctx context.Context, groupID string) (*ChildGroupResults, error) {
	job := c.currentJob()
	if groupID == "" {
		groupID = "default"
	}
	group, err := c.Client.ChildResults(ctx, job.ID, ChildResultsOptions{PartitionKey: job.PartitionKey, GroupID: groupID})
	if err != nil {
		return nil, err
	}
	if group == nil {
		return nil, fmt.Errorf("flow %q has no child group %q", job.ID, groupID)
	}
	return group, nil
}
