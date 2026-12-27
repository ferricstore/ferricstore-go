package check

import (
	"fmt"
	"go/ast"
	"go/types"
	"slices"
)

// kindOfCall maps the functions of the SDK that make an outcome to what they
// make.
var kindOfCall = map[string]string{
	"TransitionTo": transition,
	"CompleteWith": completed,
	"FailWith":     failed,
	"RetryWith":    retried,
	"ReleaseWith":  released,
}

// kindOfStruct does the same for the types of the outcomes.
var kindOfStruct = map[string]string{
	"TransitionResult":      transition,
	"CompleteResult":        completed,
	"FailResult":            failed,
	"RetryResult":           retried,
	"ReleaseResult":         released,
	"WaitForChildrenResult": children,
	"AppliedOutcome":        applied,
}

// byHand holds the methods of the client that move or end a Flow at once.
var byHand = []string{
	"Advance", "Cancel", "CancelMany", "Complete", "CompleteAndClaim", "CompleteMany", "Fail", "FailMany",
	"Release", "ReleaseMany", "Retry", "RetryMany", "Rewind", "SpawnChildren", "Step", "StepContinue",
	"Transition", "TransitionMany",
}

func outcomeType(of types.Type) bool {
	if of == nil {
		return false
	}
	name := sdkType(of)
	return name == "Outcome" || kindOfStruct[name] != ""
}

// value follows an expression, and tells every outcome that it may be.
func (r *reader) value(node ast.Expr, here *point, frame *frame) (*point, []*outcome) {
	var end *point
	var outcomes []*outcome
	for _, way := range r.ways(node, here, frame) {
		end = join(end, way.point)
		outcomes = union(outcomes, way.outcomes)
	}
	return end, outcomes
}

// ways follows an expression, and tells which outcome belongs to which state of
// the Flow. It is empty when the program ends there.
func (r *reader) ways(node ast.Expr, here *point, frame *frame) []result {
	if here == nil {
		return nil
	}
	one := func(end *point, found ...*outcome) []result { return []result{{point: end, outcomes: found}} }
	switch node := node.(type) {
	case *ast.ParenExpr:
		return r.ways(node.X, here, frame)
	case *ast.UnaryExpr:
		return r.ways(node.X, here, frame)
	case *ast.StarExpr:
		return r.ways(node.X, here, frame)
	case *ast.TypeAssertExpr:
		return r.ways(node.X, here, frame)
	case *ast.FuncLit:
		return one(here)
	case *ast.CallExpr:
		return r.call(node, here, frame)
	case *ast.CompositeLit:
		end := r.parts(node, here, frame)
		if kind := kindOfStruct[sdkType(r.info.TypeOf(node))]; kind != "" {
			return one(end, r.fromOptions(kind, node, value{node, frame.scope}))
		}
		return one(end)
	}
	if isNil(r.info, node) {
		return one(here, r.outcome(outcome{kind: nothing, node: node, literal: true}))
	}
	if !outcomeType(r.info.TypeOf(node)) {
		return one(r.parts(node, here, frame))
	}
	return one(r.parts(node, here, frame), r.held(node, here, frame)...)
}

// held returns the outcomes of a variable, a field or an entry of a table.
func (r *reader) held(node ast.Expr, here *point, frame *frame) []*outcome {
	if object := r.variable(node); object != nil {
		if found, ok := here.held[object]; ok {
			return found
		}
	}
	found := r.values(value{node, frame.scope})
	var outcomes []*outcome
	for _, each := range found.values {
		if each.expr == node {
			return []*outcome{r.outcome(outcome{kind: unread, node: node})}
		}
		var made *outcome
		switch part := each.expr.(type) {
		case *ast.CallExpr:
			made = r.fromCall(part, each.scope)
		case *ast.CompositeLit:
			if kind := kindOfStruct[sdkType(r.info.TypeOf(part))]; kind != "" {
				made = r.fromOptions(kind, part, each)
			}
		}
		if made == nil {
			made = r.outcome(outcome{kind: unread, node: node})
		}
		outcomes = union(outcomes, []*outcome{made})
	}
	if found.open {
		outcomes = union(outcomes, []*outcome{r.outcome(outcome{kind: unread, node: node})})
	}
	return outcomes
}

// fromCall returns the outcome that a call of the SDK makes, or nil.
func (r *reader) fromCall(call *ast.CallExpr, around *scope) *outcome {
	name := r.sdkName(call)
	if name == "WaitForChildren" {
		return r.waitForChildren(call, value{argument(call, 1), around})
	}
	kind := kindOfCall[name]
	if kind == "" {
		return nil
	}
	made := outcome{kind: kind, node: call}
	if kind == transition {
		target := setting{values: []value{{argument(call, 0), around}}}
		holder := r.holder(call)
		for _, later := range r.laterOn(holder, "ToState") {
			target.values = append(target.values, value{later, around})
		}
		made.targets = r.textsOf(target)
		made.waits = len(r.laterOn(holder, "RunAtMS")) > 0
	}
	return r.outcome(made)
}

// fromOptions returns the outcome that a struct such as TransitionResult is.
func (r *reader) fromOptions(kind string, node ast.Expr, options value) *outcome {
	made := outcome{kind: kind, node: node}
	holder := r.holder(node)
	field := func(name string) setting {
		found := r.setting(options, name)
		if options.expr != node || holder == nil {
			return found
		}
		for _, later := range r.laterOn(holder, name) {
			found.values = append(found.values, value{later, options.scope})
		}
		return found
	}
	switch kind {
	case transition:
		if name, ok := node.(*ast.Ident); ok {
			holder = nil
			options.expr = name
		}
		made.targets = r.textsOf(field("ToState"))
		made.waits = !field("RunAtMS").empty()
	case children:
		return r.waitForChildren(node, options)
	}
	return r.outcome(made)
}

func (r *reader) waitForChildren(node ast.Expr, options value) *outcome {
	made := outcome{
		kind:    children,
		node:    node,
		targets: r.textsOf(r.setting(options, "WaitState")),
		success: r.textsOf(r.setting(options, "Success")),
		failure: r.textsOf(r.setting(options, "Failure")),
	}
	if r.ignoresFailedChildren(options) {
		made.failure = made.success
	}
	return r.outcome(made)
}

// ignoresFailedChildren is true when children that failed never send their parent
// to the state Failure. With "any" it goes there when not one of them went well.
func (r *reader) ignoresFailedChildren(options value) bool {
	is := func(field, text string) bool {
		found := r.textsOf(r.setting(options, field))
		return found != nil && len(found.texts) == 1 && found.texts[0] == text
	}
	return is("OnChildFailed", "ignore") && (r.setting(options, "Wait").empty() || is("Wait", "all"))
}

// holder returns the variable that a value is assigned to where it is made.
func (r *reader) holder(node ast.Expr) types.Object {
	parents := r.fileOf(node).parents
	var inside ast.Node = node
	for {
		switch parent := parents[inside].(type) {
		case *ast.ParenExpr, *ast.UnaryExpr:
			inside = parent
			continue
		case *ast.AssignStmt:
			for place, from := range parent.Rhs {
				if ast.Node(from) == inside && len(parent.Lhs) == len(parent.Rhs) {
					if object := r.variable(parent.Lhs[place]); object != nil {
						return object
					}
				}
			}
		case *ast.ValueSpec:
			for place, from := range parent.Values {
				if ast.Node(from) == inside && len(parent.Names) == len(parent.Values) {
					return r.info.Defs[parent.Names[place]]
				}
			}
		}
		return nil
	}
}

func (r *reader) laterOn(holder types.Object, name string) []ast.Expr {
	if holder == nil {
		return nil
	}
	return r.index.set[holder][name]
}

// parts follows the calls in a node, whatever it is.
func (r *reader) parts(node ast.Node, here *point, frame *frame) *point {
	ast.Inspect(node, func(part ast.Node) bool {
		if part == node || part == nil || here == nil {
			return here != nil
		}
		if expression, ok := part.(ast.Expr); ok {
			here, _ = r.value(expression, here, frame)
			return false
		}
		return true
	})
	return here
}

// unused follows an expression on a line of its own: an outcome in it is lost.
func (r *reader) unused(node ast.Expr, here *point, frame *frame) *point {
	end, outcomes := r.value(node, here, frame)
	r.drop(node, outcomes, here, frame)
	return end
}

func (r *reader) drop(node ast.Expr, outcomes []*outcome, here *point, frame *frame) {
	call, ok := ast.Unparen(node).(*ast.CallExpr)
	if !ok || len(here.states) == 0 || slices.ContainsFunc(r.reading.dropped, func(other drop) bool {
		return other.place.node == ast.Node(call)
	}) {
		return
	}
	isDirect := r.fromCall(call, frame.scope) != nil
	for _, each := range outcomes {
		if each.made() && (isDirect || each.kind != completed) {
			where := at{here.states[0], r.place(call)}
			r.reading.dropped = append(r.reading.dropped, drop{where, each, isDirect})
			return
		}
	}
}

// Calls

func (r *reader) call(node *ast.CallExpr, here *point, frame *frame) []result {
	if r.info.Types[node.Fun].IsType() && len(node.Args) == 1 {
		return r.ways(node.Args[0], here, frame)
	}
	name := r.sdkName(node)
	if name == "WorkflowStepResult.OutcomeOr" && len(node.Args) == 1 {
		end, outcomes := r.value(node.Args[0], here, frame)
		return []result{{point: end, outcomes: append(slices.Clone(outcomes), r.outcome(outcome{kind: applied, node: node}))}}
	}
	here = r.arguments(node, here, frame)
	if here == nil {
		return nil
	}
	r.note(node, here, frame)
	if r.ends(node) {
		for _, state := range here.states {
			r.reading.raises[state] = true
		}
		return nil
	}
	if made := r.fromCall(node, frame.scope); made != nil {
		return []result{{point: here, outcomes: []*outcome{made}}}
	}
	switch name {
	case "WorkflowContext.Step", "WorkflowContext.Advance":
		return r.move(node, name == "WorkflowContext.Step", here, frame)
	case "WorkflowStepResult.AppliedOutcome":
		return []result{{point: here, outcomes: []*outcome{r.outcome(outcome{kind: applied, node: node})}}}
	case "":
		if made := r.callee(node, frame.scope, 0); made != nil {
			return r.own(*made, node, here, frame)
		}
		return r.other(node, here, frame)
	}
	if method, ok := cutPrefix(name, "Client."); ok && slices.Contains(byHand, method) && r.mentionsContext(node) {
		r.handedOn(here)
	}
	return r.other(node, here, frame)
}

func cutPrefix(text, prefix string) (string, bool) {
	if len(text) < len(prefix) || text[:len(prefix)] != prefix {
		return "", false
	}
	return text[len(prefix):], true
}

// handedOn notes that other code may move the Flow from here.
func (r *reader) handedOn(here *point) {
	for _, state := range here.states {
		r.reading.byHand[state] = true
	}
}

func (r *reader) arguments(node *ast.CallExpr, here *point, frame *frame) *point {
	if selector, ok := ast.Unparen(node.Fun).(*ast.SelectorExpr); ok {
		here, _ = r.value(selector.X, here, frame)
	} else if literal, ok := ast.Unparen(node.Fun).(*ast.CallExpr); ok {
		here, _ = r.value(literal, here, frame)
	}
	for _, argument := range node.Args {
		if here != nil {
			here, _ = r.value(argument, here, frame)
		}
	}
	return here
}

// ends is true for a call that does not come back.
func (r *reader) ends(node *ast.CallExpr) bool {
	if name, ok := ast.Unparen(node.Fun).(*ast.Ident); ok {
		if builtin, ok := r.info.Uses[name].(*types.Builtin); ok {
			return builtin.Name() == "panic"
		}
	}
	called := r.called(node)
	if called == nil {
		return false
	}
	switch called.FullName() {
	case "os.Exit", "log.Fatal", "log.Fatalf", "log.Fatalln", "runtime.Goexit":
		return true
	}
	return false
}

// move follows ctx.Step and ctx.Advance, which move the Flow at once.
func (r *reader) move(node *ast.CallExpr, isStep bool, here *point, frame *frame) []result {
	place := 1
	if isStep {
		place = 3
		r.run(argument(node, 2), here, frame)
	}
	targets := r.texts(value{argument(node, place), frame.scope})
	moved := result{here.moved(nil), []*outcome{r.outcome(outcome{kind: applied, node: node})}, never}
	mistake := result{here, []*outcome{r.outcome(outcome{kind: mistaken, node: node})}, surely}
	if targets == nil {
		for _, state := range here.states {
			r.reading.computed = addPlace(r.reading.computed, at{state, r.place(node)})
		}
		return []result{moved, mistake}
	}
	r.edges(here.states, targets, "step", node, false)
	moved.point = here.moved(targets.texts)
	return []result{moved, mistake}
}

// run follows what Step runs, for its calls: what it returns is a value.
func (r *reader) run(node ast.Expr, here *point, frame *frame) {
	if node == nil {
		return
	}
	by := r.guards.way(node, frame.root, frame.way)
	by.inStep = true
	for _, found := range r.functionsOf(value{node, frame.scope}, 0) {
		if literal, ok := found.node.(*ast.FuncLit); ok && literal == ast.Unparen(node) {
			r.inline(literal, here, frame, by)
		} else {
			r.function(found, here, by)
		}
	}
}

// inline follows a function that is made at this place and runs here: it sees
// the variables of the handler, and may set them.
func (r *reader) inline(literal *ast.FuncLit, here *point, outer *frame, by way) *point {
	inner := &frame{scope: outer.scope, root: outer.root, way: by, kind: literal.Type}
	end := r.block(literal.Body.List, here, inner)
	for _, each := range inner.returns {
		end = join(end, each.point)
	}
	return end
}

// own follows a function of the project.
func (r *reader) own(run function, node *ast.CallExpr, here *point, frame *frame) []result {
	by := r.guards.way(node, frame.root, frame.way)
	var ends []result
	if literal, ok := run.node.(*ast.FuncLit); ok && r.isIn(literal, frame.root) {
		key := fmt.Sprint("inline ", literal.Pos())
		if slices.Contains(r.active, key) || len(r.active) > maxCalls {
			return []result{{point: here}} // It calls itself.
		}
		r.active = append(r.active, key)
		defer func() { r.active = r.active[:len(r.active)-1] }()
		inner := *frame
		inner.scope, inner.way, inner.kind, inner.returns, inner.jumps = run.scope, by, literal.Type, nil, nil
		r.follow(literal.Body, here, &inner)
		return inner.returns
	}
	for _, end := range r.function(run, here, by) {
		ends = append(ends, result{&point{end.point.states, here.held, nil}, end.outcomes, end.mistake})
	}
	if ends == nil && !r.follows(run, here, by) {
		return nil // It never comes back.
	}
	return distinct(ends)
}

// follows is true when a function is being followed already: it calls itself.
func (r *reader) follows(run function, here *point, by way) bool {
	_, isKnown := r.known[r.key(run, newPoint(here.states), by)]
	return !isKnown
}

func (r *reader) isIn(node, root ast.Node) bool {
	return root.Pos() <= node.Pos() && node.End() <= root.End()
}

// other follows a call of code that is not in the project.
func (r *reader) other(node *ast.CallExpr, here *point, frame *frame) []result {
	// It may run the functions that it gets, as errgroup.Go does.
	by := r.guards.way(node, frame.root, frame.way)
	for _, argument := range node.Args {
		literal, ok := ast.Unparen(argument).(*ast.FuncLit)
		if ok {
			here = join(here, r.inline(literal, here, frame, by))
		}
	}
	if r.givesContext(node) {
		r.handedOn(here)
	}
	answer := r.info.TypeOf(node)
	if several, ok := answer.(*types.Tuple); ok {
		answer = nil
		for each := range several.Variables() {
			if outcomeType(each.Type()) {
				answer = each.Type()
			}
		}
	}
	if outcomeType(answer) {
		return []result{{point: here, outcomes: []*outcome{r.outcome(outcome{kind: unread, node: node})}}}
	}
	return []result{{point: here}}
}

// givesContext is true when a function gets the WorkflowContext as one, so that
// it can move the Flow. A log that takes anything does not.
func (r *reader) givesContext(node *ast.CallExpr) bool {
	signature, ok := r.info.TypeOf(node.Fun).(*types.Signature)
	if !ok || r.sdkName(node) != "" {
		return false
	}
	for each := range signature.Params().Variables() {
		if sdkType(each.Type()) == "WorkflowContext" {
			return true
		}
	}
	return false
}

func (r *reader) mentionsContext(node ast.Node) bool {
	found := false
	ast.Inspect(node, func(part ast.Node) bool {
		if name, ok := part.(*ast.Ident); ok {
			if object := r.info.Uses[name]; object != nil && sdkType(object.Type()) == "WorkflowContext" {
				found = true
			}
		}
		return !found
	})
	return found
}

func (r *reader) note(node *ast.CallExpr, here *point, frame *frame) {
	key := callKey{node, frame.way}
	made := r.reading.calls[key]
	if made == nil {
		made = &callMade{
			call: node, scope: frame.scope, context: r.contextAt(node), root: frame.root,
			way: frame.way, states: map[string]bool{},
		}
		r.reading.calls[key] = made
		r.reading.order = append(r.reading.order, key)
	}
	for _, state := range here.states {
		made.states[state] = true
	}
}

// contextAt returns what the functions around a place call the WorkflowContext.
func (r *reader) contextAt(node ast.Node) string {
	parents := r.fileOf(node).parents
	for ; node != nil; node = parents[node] {
		var kind *ast.FuncType
		switch node := node.(type) {
		case *ast.FuncLit:
			kind = node.Type
		case *ast.FuncDecl:
			kind = node.Type
		default:
			continue
		}
		for _, field := range kind.Params.List {
			for _, name := range field.Names {
				if name.Name != "_" && sdkType(r.info.TypeOf(field.Type)) == "WorkflowContext" {
					return name.Name
				}
			}
		}
	}
	return ""
}
