package check

import (
	"cmp"
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"maps"
	"slices"
	"strings"
)

const (
	// maxCalls is how many functions that call each other are followed.
	maxCalls = 25
	// maxFunctions is how many functions are followed for one handler.
	maxFunctions = 10_000
)

// What a handler can return. A transition has its targets, and an applied
// outcome means that the Flow moved already.
const (
	transition = "transition"
	children   = "children"
	completed  = "completed"
	failed     = "failed"
	retried    = "retry"
	released   = "release"
	applied    = "applied"
	// nothing is nil, and mistaken is a nil with an error beside it.
	nothing  = "nothing"
	mistaken = "error"
	unread   = "unread"
)

// outcome is a decision that some code makes.
type outcome struct {
	kind    string
	node    ast.Node
	targets *names
	// waits is true when the Flow is not due at once.
	waits bool
	// literal is true for a nil that is written in a return.
	literal bool
	// success, failure and targets are the states of a wait for children.
	success, failure *names
}

func (o *outcome) made() bool {
	switch o.kind {
	case transition, children, completed, failed, retried, released:
		return true
	}
	return false
}

// edge is a way from one state to another, and the code that opens it.
type edge struct {
	source, target string
	by             string
	place          place
	sure           bool
	waits          bool
}

// at is a piece of code, and the state in which the Flow comes there.
type at struct {
	state string
	place place
}

// drop is an outcome that nothing returns.
type drop struct {
	at
	outcome *outcome
	sure    bool
}

// empty is a return without an outcome and without an error.
type empty struct {
	at
	sure bool
}

// callMade is a call that a handler makes, and what is known of the way there.
type callMade struct {
	call  *ast.CallExpr
	scope *scope
	// context is what this function calls the WorkflowContext, or "".
	context string
	root    ast.Node
	way     way
	states  map[string]bool
}

// way says how a handler comes to a line, besides the state its Flow is in.
type way struct {
	inStep, inLoop, once, byEffect bool
}

type callKey struct {
	call *ast.CallExpr
	way  way
}

// reading is what the handlers of a workflow do.
type reading struct {
	edges  []edge
	ends   map[string]map[string]bool
	raises map[string]bool
	byHand map[string]bool
	// computed are targets, and unread outcomes, that cannot be read.
	computed []at
	unread   []at
	dropped  []drop
	empty    []empty
	calls    map[callKey]*callMade
	order    []callKey
}

func readHandlers(p *program, flow *workflow, guards *guards) *reading {
	found := &reading{
		ends: map[string]map[string]bool{}, raises: map[string]bool{},
		byHand: map[string]bool{}, calls: map[callKey]*callMade{},
	}
	for _, state := range flow.order {
		handler := flow.handlers[state]
		if handler.run == nil {
			found.unread = append(found.unread, at{state, handler.place})
			continue
		}
		reader := &reader{program: p, reading: found, guards: guards, known: map[string][]result{}, comesBack: map[string]bool{}}
		for _, result := range reader.function(*handler.run, newPoint([]string{state}), way{}) {
			for _, from := range result.point.states {
				for _, outcome := range result.outcomes {
					reader.settle(from, outcome)
				}
			}
		}
	}
	return found
}

// point is where the code can be: the states that the Flow may be in, and the
// outcomes that variables hold. It does not change.
type point struct {
	states []string
	held   map[types.Object][]*outcome
	last   *lastError
}

func newPoint(states []string) *point {
	return &point{states: states, held: map[types.Object][]*outcome{}}
}

func (p *point) moved(states []string) *point {
	return &point{sorted(states), p.held, nil}
}

func (p *point) with(object types.Object, outcomes []*outcome) *point {
	held := maps.Clone(p.held)
	held[object] = outcomes
	return &point{p.states, held, p.last}
}

// afterCallback is where the code can be when other code got a function that ends at
// a point. A variable that it sets is taken to be set.
func (p *point) afterCallback(end *point) *point {
	all := join(p, end)
	if end == nil {
		return all
	}
	for object, outcomes := range end.held {
		if before := p.held[object]; !slices.Equal(before, outcomes) {
			all = all.with(object, union(withoutNothing(before), outcomes))
		}
	}
	return all
}

func withoutNothing(outcomes []*outcome) []*outcome {
	return slices.DeleteFunc(slices.Clone(outcomes), func(each *outcome) bool { return each.kind == nothing })
}

func sorted(texts []string) []string {
	return slices.Compact(slices.Sorted(slices.Values(texts)))
}

func (p *point) equal(q *point) bool {
	return slices.Equal(p.states, q.states) && maps.EqualFunc(p.held, q.held, slices.Equal[[]*outcome]) &&
		p.last.equal(q.last)
}

// join is where the code can be when several ways come together.
func join(points ...*point) *point {
	var all *point
	for _, each := range points {
		switch {
		case each == nil:
		case all == nil:
			all = each
		case !all.equal(each):
			held := maps.Clone(all.held)
			for object, outcomes := range each.held {
				held[object] = union(held[object], outcomes)
			}
			joined := &point{sorted(slices.Concat(all.states, each.states)), held, nil}
			if all.last.equal(each.last) {
				joined.last = all.last
			}
			all = joined
		}
	}
	return all
}

func union(first, second []*outcome) []*outcome {
	all := slices.Concat(first, second)
	slices.SortFunc(all, func(a, b *outcome) int {
		return cmp.Or(cmp.Compare(position(a.node), position(b.node)), strings.Compare(a.kind, b.kind))
	})
	return slices.Compact(all)
}

func position(node ast.Node) token.Pos {
	if node == nil {
		return 0
	}
	return node.Pos()
}

// result is one way in which a function ends.
type result struct {
	point    *point
	outcomes []*outcome
	mistake  mistake
}

// frame is one function that is being followed.
type frame struct {
	scope   *scope
	root    ast.Node
	way     way
	kind    *ast.FuncType
	returns []result
	// jumps are the loops, switches and labels around the line.
	jumps []*jump
	// gotos are the points that a goto comes from, for each label.
	gotos map[string]*point
	// deferred are the outcomes that deferred functions put into a named result.
	deferred []*outcome
}

type jump struct {
	label     string
	isLoop    bool
	breaks    []*point
	continues []*point
}

type reader struct {
	*program
	reading *reading
	guards  *guards
	active  []string
	// around are the functions that are being followed.
	around []ast.Node
	// comesBack has the active functions that something in them comes back to.
	comesBack map[string]bool
	// open are the functions without an end that wait for one of those.
	open []string
	// followed counts the functions of this handler.
	followed int
	known    map[string][]result
	made     map[string]*outcome
}

func (r *reader) settle(state string, found *outcome) {
	reading := r.reading
	here := func() at { return at{state, r.place(found.node)} }
	switch found.kind {
	case transition:
		if found.targets == nil {
			reading.computed = addPlace(reading.computed, here())
		} else {
			r.edges([]string{state}, found.targets, transition, found.node, found.waits)
		}
	case children:
		if found.targets == nil {
			reading.computed = addPlace(reading.computed, here())
			return
		}
		r.edges([]string{state}, found.targets, "wait", found.node, false)
		for _, after := range []*names{found.success, found.failure} {
			if after == nil {
				reading.computed = addPlace(reading.computed, here())
			} else {
				r.edges(found.targets.texts, after, children, found.node, false)
			}
		}
	case unread:
		reading.unread = addPlace(reading.unread, here())
	case mistaken:
		reading.raises[state] = true
	case nothing:
		reading.empty = append(reading.empty, empty{here(), found.literal})
		reading.end(state, failed) // The worker fails it.
	case applied:
	default:
		reading.end(state, found.kind)
	}
}

func (r *reading) end(state, how string) {
	if r.ends[state] == nil {
		r.ends[state] = map[string]bool{}
	}
	r.ends[state][how] = true
}

func addPlace(places []at, one at) []at {
	if slices.ContainsFunc(places, func(other at) bool {
		return other.state == one.state && other.place.node == one.place.node
	}) {
		return places
	}
	return append(places, one)
}

func (r *reader) edges(sources []string, targets *names, by string, node ast.Node, waits bool) {
	for _, source := range sources {
		for _, target := range targets.texts {
			one := edge{source, target, by, r.place(node), targets.sure, waits}
			if !slices.Contains(r.reading.edges, one) {
				r.reading.edges = append(r.reading.edges, one)
			}
		}
	}
}

// Functions

// function follows a function, and tells where it returns and with what.
func (r *reader) function(run function, start *point, by way) []result {
	begin := newPoint(start.states)
	key := r.key(run, begin, by)
	if found, ok := r.known[key]; ok {
		return found
	}
	if begin := r.begin(key); begin != "" {
		r.comesBack[begin] = true
		return nil // It calls itself: that adds nothing new.
	}
	if len(r.active) == 0 {
		r.followed = 0
	}
	r.followed++
	if len(r.active) > maxCalls || r.followed > maxFunctions {
		return r.unread(run, begin, r.around[0])
	}
	r.active, r.around = append(r.active, key), append(r.around, run.node)
	frame := &frame{scope: run.scope, root: run.node, way: by, kind: run.kind()}
	r.follow(run.body(), begin, frame)
	r.active, r.around = r.active[:len(r.active)-1], r.around[:len(r.around)-1]
	r.known[key] = r.settled(key, distinct(frame.returns), run, begin)
	return r.known[key]
}

// settled is what a function returns, when it may be one that has no end.
func (r *reader) settled(key string, found []result, run function, begin *point) []result {
	isAround := r.comesBack[key]
	delete(r.comesBack, key)
	if len(r.comesBack) > 0 {
		// It comes back to a function around it, and only that one can tell. Until
		// then it is known to have no end, so that it is followed once.
		if len(found) == 0 {
			r.open = append(r.open, key)
		}
		return found
	}
	for _, each := range r.open {
		delete(r.known, each)
	}
	r.open = nil
	if len(found) == 0 && isAround {
		// No code runs in a circle for ever: there is another function, which is not
		// in the project.
		return r.unread(run, begin, run.node)
	}
	return found
}

// begin returns the call that a function comes back to: one that is the same, or
// the first one when it gives itself another text each time.
func (r *reader) begin(key string) string {
	if slices.Contains(r.active, key) {
		return key
	}
	if len(r.active) > maxCalls {
		times := map[ast.Node]int{}
		for _, node := range r.around {
			times[node]++
		}
		for place, node := range r.around {
			if times[node] > 2 {
				return r.active[place]
			}
		}
	}
	return ""
}

// unread is what is known of a function that is not followed. node is the place
// to tell: one place for all that is too deep, so that it is no new way each time.
func (r *reader) unread(run function, here *point, node ast.Node) []result {
	if results := run.kind().Results; results != nil {
		for _, field := range results.List {
			if outcomeType(r.info.TypeOf(field.Type)) {
				return []result{{point: here, outcomes: []*outcome{r.outcome(outcome{kind: unread, node: node})}}}
			}
		}
	}
	return []result{{point: here}}
}

// distinct leaves out the ways to end that are there already.
func distinct(ends []result) []result {
	var found []result
	for _, end := range ends {
		if !slices.ContainsFunc(found, func(other result) bool {
			return other.mistake == end.mistake && other.point.equal(end.point) && slices.Equal(other.outcomes, end.outcomes)
		}) {
			found = append(found, end)
		}
	}
	return found
}

// follow goes through the body of a function, and leaves its ways to end in the
// frame.
func (r *reader) follow(body *ast.BlockStmt, begin *point, frame *frame) {
	for _, object := range r.named(frame.kind) {
		if outcomeType(object.Type()) {
			begin = begin.with(object, []*outcome{r.outcome(outcome{kind: nothing, node: frame.kind})})
		}
	}
	if end := r.block(body.List, begin, frame); end != nil {
		frame.returns = append(frame.returns, result{point: end})
	}
}

// named returns the results of a function that have a name.
func (r *reader) named(kind *ast.FuncType) []types.Object {
	var found []types.Object
	if kind.Results == nil {
		return nil
	}
	for _, field := range kind.Results.List {
		for _, name := range field.Names {
			if object := r.info.Defs[name]; object != nil {
				found = append(found, object)
			}
		}
	}
	return found
}

// key tells calls apart that may lead somewhere else: by the state of the Flow,
// and by the texts and functions that they are given.
func (r *reader) key(run function, start *point, by way) string {
	var key strings.Builder
	fmt.Fprintf(&key, "%d %v %v", run.node.Pos(), start.states, by)
	for around := run.scope; around != nil; around = around.outer {
		for _, object := range slices.SortedFunc(maps.Keys(around.given), func(a, b types.Object) int {
			return cmp.Compare(a.Pos(), b.Pos())
		}) {
			given := around.given[object]
			fmt.Fprintf(&key, " %d=", object.Pos())
			if given.expr == nil {
				continue
			}
			switch kind := object.Type().Underlying().(type) {
			case *types.Basic:
				if kind.Info()&types.IsString != 0 {
					if texts := r.texts(given); texts != nil {
						fmt.Fprintf(&key, "%q", texts.texts)
					}
				}
			case *types.Signature:
				for _, found := range r.functionsOf(given, 0) {
					fmt.Fprintf(&key, "f%d", found.node.Pos())
				}
			default:
				fmt.Fprintf(&key, "e%d", r.origin(given))
			}
		}
	}
	return key.String()
}

// outcome returns the same pointer for the same decision, so that they can be
// compared.
func (r *reader) outcome(found outcome) *outcome {
	texts := func(of *names) string {
		if of == nil {
			return "?"
		}
		return fmt.Sprintf("%q%t", of.texts, of.sure)
	}
	key := fmt.Sprint(found.kind, position(found.node), found.waits, found.literal,
		texts(found.targets), texts(found.success), texts(found.failure))
	if r.made == nil {
		r.made = map[string]*outcome{}
	}
	if r.made[key] == nil {
		r.made[key] = &found
	}
	return r.made[key]
}
