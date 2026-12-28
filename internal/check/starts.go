package check

import "go/ast"

// Where the code starts new Flows, and in which state.

// start is a call that makes a Flow.
type start struct {
	flow            *workflow
	flowType        string
	namesAState     bool
	namesAPartition bool
}

// begin is a call, or a ChildSpec, that puts new Flows in a state by itself.
type begin struct {
	flowType string
	states   *names
	// isNamed is false when the state is left out, and the server takes "queued".
	isNamed bool
	isChild bool
	place   place
}

func (f *finder) start(call *ast.CallExpr, options value, stateField string) {
	flowType, state := f.text(f.setting(options, "Type")), f.setting(options, stateField)
	states := &names{[]string{firstState}, true}
	if !state.empty() {
		states = f.textsOf(state)
	}
	if !state.empty() || flowType != "" {
		f.mention(&f.flows.entered, options.expr, flowType, states)
	}
	f.flows.starts = append(f.flows.starts, start{
		flowType: flowType, namesAState: !state.empty(), namesAPartition: f.namesAPartition(options),
	})
	f.begin(call, flowType, states, !state.empty(), false)
}

func (f *finder) namesAPartition(options value) bool {
	partition := f.setting(options, "PartitionKey")
	return len(partition.values) > 0 && f.text(partition) == "" || f.text(partition) != ""
}

func (f *finder) begin(node ast.Node, flowType string, states *names, isNamed, isChild bool) {
	if flowType != "" && states != nil {
		f.flows.begins = append(f.flows.begins, begin{flowType, states, isNamed, isChild, f.place(node)})
	}
}

// schedule reads the Flow that a schedule makes each time. It knows no workflow,
// so without a state the Flow starts in "queued".
func (f *finder) schedule(call *ast.CallExpr, target setting) {
	if target.open {
		f.mention(&f.flows.entered, call, "", nil)
	}
	for _, table := range target.values {
		flowType, state := f.text(f.entry(table, "type")), f.entry(table, "state")
		states := &names{[]string{firstState}, true}
		if !state.empty() {
			states = f.textsOf(state)
		}
		f.mention(&f.flows.entered, call, flowType, states)
		partition := !f.entry(table, "partition_key").empty()
		f.flows.starts = append(f.flows.starts, start{flowType: flowType, namesAState: true, namesAPartition: partition})
		f.begin(call, flowType, states, !state.empty(), false)
	}
}
