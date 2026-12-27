package check

import (
	"cmp"
	"go/ast"
	"go/token"
	"go/types"
	"slices"
	"strings"
)

// firstState is where a Flow starts when nothing else is said.
const firstState = "queued"

const aStateName = "the name of the state"

// place is a piece of code that a message points to.
type place struct {
	file *sourceFile
	node ast.Node
	// at is where the line of the message is. In a chain of calls that is the
	// name of the method, and not the begin of the chain.
	at token.Pos
	// last is the last position whose line may hold a comment about it.
	last token.Pos
}

func (p *program) place(node ast.Node) place {
	found := place{p.fileOf(node), node, node.Pos(), node.End()}
	if call, ok := node.(*ast.CallExpr); ok {
		if selector, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr); ok {
			found.at = selector.Sel.Pos()
		}
	}
	return found
}

// handler is what a workflow does in one state.
type handler struct {
	state string
	// run is nil when the function cannot be read.
	run   *function
	place place
	// policy is the FlowStatePolicy, if one is given.
	policy *value
}

// workflow is a call of WorkflowClient.Workflow with the handlers that are added
// to it.
type workflow struct {
	name     string
	flowType string
	place    place
	first    *names
	// firstIsEmpty is true when "" was given: the server takes "queued" then.
	firstIsEmpty bool
	handlers     map[string]*handler
	// order holds the states as they are in the code.
	order []string
	// unread holds what cannot be read. There may be more handlers then.
	unread []unreadPlace
	// madeHere is false for a parameter that nothing in the project gives.
	madeHere bool
}

type unreadPlace struct {
	place place
	what  string
}

// signal is a call that moves a Flow. A nil stands for what cannot be read.
type signal struct {
	leaves, enters *names
	place          place
}

// mention names states of a type in code that is no workflow. An empty type
// stands for any or an unknown one, and nil for states that cannot be read.
type mention struct {
	flowType string
	states   *names
	file     *sourceFile
}

// start is a call that makes a Flow.
type start struct {
	flow            *workflow
	flowType        string
	namesAState     bool
	namesAPartition bool
}

// retryRule is where a Flow goes when its last attempt failed.
type retryRule struct {
	flow     *workflow
	flowType string
	// state is empty for all of them.
	state  string
	target string
	place  place
}

// flows is everything that the code says about workflows.
type flows struct {
	program    *program
	workflows  []*workflow
	signals    []signal
	claimed    []mention
	entered    []mention
	starts     []start
	childTypes map[string]bool
	rules      []retryRule
}

type finder struct {
	*program
	flows  *flows
	byNode map[ast.Node]*workflow
	order  []*workflow
}

func findFlows(p *program) *flows {
	f := &finder{p, &flows{program: p, childTypes: map[string]bool{}}, map[ast.Node]*workflow{}, nil}
	for _, call := range p.index.calls {
		if p.sdkName(call) == "WorkflowClient.Workflow" && len(call.Args) == 2 {
			f.workflow(call)
		}
	}
	for _, call := range p.index.calls {
		if p.sdkName(call) == "Workflow.State" && len(call.Args) >= 2 {
			for _, around := range p.scopesOf(call, 0) {
				f.handler(call, around)
			}
		}
	}
	for _, call := range p.index.calls {
		f.other(call)
	}
	for _, literal := range p.index.literals {
		f.literal(literal)
	}
	for _, flow := range f.order {
		if len(flow.handlers) == 0 && len(flow.unread) == 0 {
			continue
		}
		for state := range flow.handlers {
			flow.order = append(flow.order, state)
		}
		slices.SortFunc(flow.order, func(a, b string) int {
			return cmp.Or(cmp.Compare(flow.handlers[a].place.at, flow.handlers[b].place.at), strings.Compare(a, b))
		})
		f.flows.workflows = append(f.flows.workflows, flow)
	}
	return f.flows
}

// sdkName returns "TransitionTo" or "Client.Signal" for a call of the SDK, and
// "" for any other.
func (p *program) sdkName(call *ast.CallExpr) string {
	called := p.called(call)
	if called == nil || called.Pkg() == nil || called.Pkg().Path() != sdkPath {
		return ""
	}
	receiver := called.Signature().Recv()
	if receiver == nil {
		return called.Name()
	}
	return sdkType(receiver.Type()) + "." + called.Name()
}

// sdkType returns the name of a type of the SDK, also of a pointer to it.
func sdkType(of types.Type) string {
	if pointer, ok := of.(*types.Pointer); ok {
		of = pointer.Elem()
	}
	named, ok := types.Unalias(of).(*types.Named)
	if !ok || named.Obj().Pkg() == nil || named.Obj().Pkg().Path() != sdkPath {
		return ""
	}
	return named.Obj().Name()
}

func (f *finder) add(node ast.Node, flow *workflow) *workflow {
	f.byNode[node] = flow
	f.order = append(f.order, flow)
	return flow
}

func (f *finder) workflow(call *ast.CallExpr) {
	flow := &workflow{place: f.place(call), handlers: map[string]*handler{}, madeHere: true}
	flow.flowType = f.oneText(value{call.Args[0], nil})
	flow.name = cmp.Or(flow.flowType, f.code(call.Args[0]))
	flow.first = f.texts(value{call.Args[1], nil})
	if flow.first != nil && slices.Equal(flow.first.texts, []string{""}) {
		flow.first.texts, flow.firstIsEmpty = []string{firstState}, true
	}
	f.add(call, flow)
}

func (p *program) oneText(given value) string {
	if found := p.texts(given); found != nil && len(found.texts) == 1 {
		return found.texts[0]
	}
	return ""
}

// workflowsOf finds the workflows that an expression stands for.
func (f *finder) workflowsOf(given value) []*workflow {
	var found []*workflow
	seen := map[ast.Expr]bool{}
	waiting := []value{given}
	for len(waiting) > 0 {
		each := waiting[0]
		waiting = waiting[1:]
		if each.expr == nil || seen[each.expr] {
			continue
		}
		seen[each.expr] = true
		for _, made := range f.values(each).values {
			call, ok := made.expr.(*ast.CallExpr)
			if !ok {
				continue
			}
			if flow := f.byNode[call]; flow != nil {
				if !slices.Contains(found, flow) {
					found = append(found, flow)
				}
			} else if f.sdkName(call) == "Workflow.State" {
				waiting = append(waiting, value{argument(call, -1), made.scope})
			}
		}
	}
	return found
}

// scopesOf says what the parameters and the loop variables around a call may be:
// one scope for each caller, and for each row of a table.
func (p *program) scopesOf(call *ast.CallExpr, depth int) []*scope {
	const tooMany = 5
	parents := p.fileOf(call).parents
	var loops []*ast.RangeStmt
	var declared *ast.FuncDecl
	for node := parents[call]; node != nil && declared == nil; node = parents[node] {
		switch node := node.(type) {
		case *ast.RangeStmt:
			loops = append(loops, node)
		case *ast.FuncDecl:
			declared = node
		}
	}
	scopes := []*scope{nil}
	if declared != nil && depth < tooMany {
		if object, ok := p.info.Defs[declared.Name].(*types.Func); ok && len(p.index.callers[object]) > 0 {
			scopes = nil
			for _, caller := range p.index.callers[object] {
				for _, around := range p.scopesOf(caller, depth+1) {
					if made := p.callee(caller, around, 0); made != nil {
						scopes = append(scopes, made.scope)
					}
				}
			}
			if len(scopes) == 0 {
				scopes = []*scope{nil}
			}
		}
	}
	for _, loop := range slices.Backward(loops) {
		scopes = p.rows(loop, scopes)
	}
	return scopes
}

// rows binds the variables of a loop to each row of the table that it goes
// through.
func (p *program) rows(loop *ast.RangeStmt, scopes []*scope) []*scope {
	var found []*scope
	for _, around := range scopes {
		tables := p.values(value{loop.X, around})
		if len(tables.values) == 0 {
			return scopes
		}
		for _, table := range tables.values {
			literal, ok := table.expr.(*ast.CompositeLit)
			if !ok || tables.open {
				return scopes
			}
			for _, element := range literal.Elts {
				given := map[types.Object]value{}
				if pair, ok := element.(*ast.KeyValueExpr); ok {
					p.bind(given, loop.Key, value{pair.Key, table.scope})
					element = pair.Value
				}
				p.bind(given, loop.Value, value{element, table.scope})
				found = append(found, &scope{around, given})
			}
		}
	}
	return found
}

func (p *program) bind(given map[types.Object]value, name ast.Expr, to value) {
	if ident, ok := name.(*ast.Ident); ok {
		if object := p.info.ObjectOf(ident); object != nil {
			given[object] = to
		}
	}
}

func (f *finder) handler(call *ast.CallExpr, around *scope) {
	owner := argument(call, -1)
	owners := f.workflowsOf(value{owner, around})
	if len(owners) == 0 {
		owners = []*workflow{f.partOfAWorkflow(owner)}
	}
	where := f.place(call)
	states := f.texts(value{call.Args[0], around})
	made := &handler{place: where}
	if found := f.functionsOf(value{call.Args[1], around}, 0); len(found) == 1 {
		made.run = &found[0]
		where.last = found[0].body().Lbrace
		if where.last < where.at || where.last > call.End() {
			where.last = call.End()
		}
		made.place = where
	}
	if len(call.Args) > 2 {
		made.policy = &value{call.Args[2], around}
	}
	for _, flow := range owners {
		if states == nil || !states.sure {
			flow.unread = append(flow.unread, unreadPlace{where, aStateName})
			continue
		}
		for _, state := range states.texts {
			if flow.handlers[state] == nil {
				own := *made
				own.state = state
				flow.handlers[state] = &own
			}
		}
	}
}

// partOfAWorkflow stands for a workflow that is made elsewhere, such as one that
// a function gets from another module.
func (f *finder) partOfAWorkflow(owner ast.Expr) *workflow {
	for {
		call, ok := ast.Unparen(owner).(*ast.CallExpr)
		if !ok || f.sdkName(call) != "Workflow.State" {
			break
		}
		owner = argument(call, -1)
	}
	name := f.code(owner)
	object := f.variable(owner)
	for _, flow := range f.order {
		if !flow.madeHere && object != nil && f.variable(flow.place.node.(ast.Expr)) == object {
			return flow
		}
	}
	where := f.place(owner)
	return f.add(owner, &workflow{
		name:     name,
		place:    where,
		handlers: map[string]*handler{},
		unread:   []unreadPlace{{where, "which workflow this is"}},
	})
}

// Who else moves Flows.

func (f *finder) other(call *ast.CallExpr) {
	name := f.sdkName(call)
	argumentAt := func(place int) value { return value{argument(call, place), nil} }
	switch name {
	case "Client.Signal", "Client.FlowSignal":
		f.signal(call, argumentAt(1))
	case "Client.Create", "Client.Enqueue", "Client.CreateMany", "Client.EnqueueMany":
		f.start(argumentAt(1), "State", nil)
	case "Client.ScheduleCreate":
		f.schedule(call, f.setting(argumentAt(2), "Target"))
	case "Client.StartAndClaim":
		f.start(argumentAt(1), "InitialState", nil)
	case "Workflow.Start":
		for _, flow := range f.workflowsOf(argumentAt(-1)) {
			f.start(argumentAt(3), "", flow)
		}
	case "Client.ClaimDue", "Client.ClaimJobs", "Client.Reclaim", "Client.ReclaimJobs":
		f.claim(call, argumentAt(1))
	case "Client.CompleteAndClaim":
		for _, claim := range f.setting(argumentAt(1), "Claim").values {
			f.claim(call, claim)
		}
	case "QueueClient.Queue":
		f.mention(&f.flows.claimed, call, f.oneText(argumentAt(0)), &names{[]string{firstState}, true})
	case "Client.Transition", "Client.TransitionMany", "Client.StepContinue":
		f.enter(call, f.setting(argumentAt(1), "ToState"))
	case "Client.Advance":
		f.enter(call, setting{values: []value{argumentAt(2)}})
	case "Client.Step":
		f.enter(call, setting{values: []value{argumentAt(4)}})
	case "Client.SpawnChildren":
		for _, field := range []string{"WaitState", "Success", "Failure"} {
			f.enter(call, f.setting(argumentAt(1), field))
		}
	case "Workflow.InstallPolicy":
		for _, flow := range f.workflowsOf(argumentAt(-1)) {
			f.policy(argumentAt(1), flow, "")
		}
	case "Client.SetPolicy", "QueueClient.InstallPolicy":
		if flowType := f.oneText(argumentAt(1)); flowType != "" {
			f.policy(argumentAt(2), nil, flowType)
		}
	default:
		if strings.HasSuffix(name, "OpenPushSubscription") {
			for place := range call.Args {
				for _, claim := range f.setting(argumentAt(place), "Claim").values {
					f.claim(call, claim)
				}
			}
		}
	}
}

func (f *finder) signal(call *ast.CallExpr, options value) {
	enters := f.setting(options, "TransitionTo")
	if enters.empty() {
		return // It only leaves a note.
	}
	var leaves *names
	if from := f.setting(options, "IfStates"); !from.open && len(from.values) > 0 {
		leaves = &names{sure: true}
		for _, each := range from.values {
			part := f.list(each)
			if part == nil {
				leaves = nil
				break
			}
			leaves.texts = append(leaves.texts, part.texts...)
		}
	}
	f.flows.signals = append(f.flows.signals, signal{leaves, f.textsOf(enters), f.place(call)})
}

func (p *program) textsOf(of setting) *names {
	if of.open || len(of.values) == 0 {
		return nil
	}
	all := &names{sure: len(of.values) == 1}
	for _, each := range of.values {
		part := p.texts(each)
		if part == nil {
			return nil
		}
		all.texts = append(all.texts, part.texts...)
		all.sure = all.sure && part.sure
	}
	return all
}

func (f *finder) start(options value, stateField string, flow *workflow) {
	found := start{flow: flow, flowType: f.text(f.setting(options, "Type"))}
	partition := f.setting(options, "PartitionKey")
	found.namesAPartition = len(partition.values) > 0 && f.text(partition) == "" || f.text(partition) != ""
	if stateField != "" {
		state := f.setting(options, stateField)
		found.namesAState = !state.empty()
		if !state.empty() {
			f.mention(&f.flows.entered, options.expr, found.flowType, f.textsOf(state))
		} else if found.flowType != "" {
			f.mention(&f.flows.entered, options.expr, found.flowType, &names{[]string{firstState}, true})
		}
	}
	f.flows.starts = append(f.flows.starts, found)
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
	}
}

func (f *finder) claim(call *ast.CallExpr, options value) {
	flowType := f.text(f.setting(options, "Type"))
	one, many := f.setting(options, "State"), f.setting(options, "States")
	if !one.empty() {
		f.mention(&f.flows.claimed, call, flowType, f.textsOf(one))
	}
	for _, states := range many.values {
		f.mention(&f.flows.claimed, call, flowType, f.list(states))
	}
	if many.open && !one.open {
		f.mention(&f.flows.claimed, call, flowType, nil)
	}
	if one.empty() && many.empty() {
		f.mention(&f.flows.claimed, call, flowType, nil) // It takes any state.
	}
}

func (f *finder) enter(node ast.Node, states setting) {
	if !states.empty() {
		f.mention(&f.flows.entered, node, "", f.textsOf(states))
	}
}

func (f *finder) mention(mentions *[]mention, node ast.Node, flowType string, states *names) {
	if node != nil {
		*mentions = append(*mentions, mention{flowType, states, f.fileOf(node)})
	}
}

func (f *finder) literal(literal *ast.CompositeLit) {
	given := value{literal, nil}
	switch sdkType(f.info.TypeOf(literal)) {
	case "ChildSpec":
		flowType := f.text(f.setting(given, "Type"))
		state := f.setting(given, "State")
		if state.empty() {
			f.mention(&f.flows.entered, literal, flowType, &names{[]string{firstState}, true})
			f.flows.childTypes[flowType] = flowType != ""
		} else {
			f.mention(&f.flows.entered, literal, flowType, f.textsOf(state))
		}
	case "RetryPolicy":
		f.enter(literal, f.setting(given, "ExhaustedTo"))
	}
}

// Policies

func (f *finder) policy(options value, flow *workflow, flowType string) {
	add := func(state string, policy value) {
		if target := f.exhaustedTo(policy); target != "" {
			f.flows.rules = append(f.flows.rules, retryRule{flow, flowType, state, target, f.place(policy.expr)})
		}
	}
	for _, retry := range f.setting(options, "Retry").values {
		add("", retry)
	}
	for _, field := range []string{"States", "StatePolicies"} {
		for _, table := range f.setting(options, field).values {
			for _, found := range f.values(table).values {
				literal, ok := found.expr.(*ast.CompositeLit)
				if !ok {
					continue
				}
				for _, element := range literal.Elts {
					pair, ok := element.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					state := f.oneText(value{pair.Key, found.scope})
					policy := value{pair.Value, found.scope}
					if field == "StatePolicies" {
						for _, retry := range f.setting(policy, "Retry").values {
							add(state, retry)
						}
					} else {
						add(state, policy)
					}
				}
			}
		}
	}
}

// exhaustedTo returns the state of your own that a RetryPolicy leads to.
func (p *program) exhaustedTo(policy value) string {
	target := p.text(p.setting(policy, "ExhaustedTo"))
	if reserved[target] != "" {
		return ""
	}
	return target
}
