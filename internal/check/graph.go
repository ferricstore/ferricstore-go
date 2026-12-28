package check

import (
	"cmp"
	"go/ast"
	"go/constant"
	"go/token"
	"maps"
	"slices"
	"strings"
)

// endStates are the states that only the server puts a Flow in, with what a
// handler writes in place of them.
var endStates = map[string]string{
	completed:   "return ferricstore.CompleteWith(nil), nil",
	failed:      "return ferricstore.FailWith(...), nil",
	"cancelled": "return ferricstore.FailWith(...), nil, or cancel the Flow from outside its handler",
}

var reserved = func() map[string]string {
	all := maps.Clone(endStates)
	all["running"] = "a state of your own: the server calls a Flow running while a worker holds it"
	return all
}()

// known is what the graph of a workflow says about one state.
type known struct {
	next   []edge
	ends   []string
	mayEnd bool
	// isWhole is false when the Flow may leave by ways that cannot be read.
	isWhole bool
}

// rules are those for one workflow.
type rules struct {
	*program
	flows   *flows
	flow    *workflow
	own     *reading
	results *results
	// mates are other workflows of the same type: another program, or another
	// value, may handle the other states.
	mates []*workflow
	// starters are the workflows of this type without handlers, and begins the
	// calls that start Flows of it without a workflow.
	starters     []*workflow
	begins       []begin
	readings     []*reading
	handled      map[string]bool
	edges        []edge
	external     map[string]bool
	firstMissing bool
	knownStates  map[string]known
}

func newRules(all *flows, flow *workflow, readings map[*workflow]*reading, external []string, results *results) *rules {
	r := &rules{
		program: all.program, flows: all, flow: flow, own: readings[flow], results: results,
		readings: []*reading{readings[flow]}, handled: map[string]bool{}, external: map[string]bool{},
		knownStates: map[string]known{},
	}
	for _, mate := range all.workflows {
		if mate != flow && flow.flowType != "" && mate.flowType == flow.flowType {
			r.mates = append(r.mates, mate)
			r.readings = append(r.readings, readings[mate])
		}
	}
	for _, each := range r.family() {
		for state := range each.handlers {
			r.handled[state] = true
		}
	}
	for _, starter := range all.starters {
		if flow.flowType != "" && starter.flowType == flow.flowType {
			r.starters = append(r.starters, starter)
		}
	}
	for _, each := range all.begins {
		if each.flowType == flow.flowType {
			r.begins = append(r.begins, each)
		}
	}
	r.edges = r.allEdges()
	for _, state := range external {
		r.external[state] = true
	}
	for _, each := range r.edges {
		if r.isMarkedExternal(each.place) {
			r.external[each.target] = true
		}
	}
	r.markExternal(flow.first, flow.place)
	for _, starter := range r.starters {
		r.markExternal(starter.first, starter.place)
	}
	for _, each := range r.begins {
		r.markExternal(each.states, each.place)
	}
	return r
}

func (r *rules) markExternal(states *names, where place) {
	if states != nil && r.isMarkedExternal(where) {
		for _, state := range states.texts {
			r.external[state] = true
		}
	}
}

func (r *rules) family() []*workflow { return append([]*workflow{r.flow}, r.mates...) }

func (r *rules) allEdges() []edge {
	var edges []edge
	for _, reading := range r.readings {
		edges = append(edges, reading.edges...)
	}
	for _, flow := range r.family() {
		for _, state := range flow.order {
			if target, where := r.afterRetries(flow, state); target != "" {
				edges = append(edges, edge{source: state, target: target, by: "retries", place: where, sure: true})
			}
		}
	}
	for _, each := range r.flows.signals {
		if each.leaves == nil || each.enters == nil {
			continue
		}
		for _, source := range each.leaves.texts {
			for _, target := range each.enters.texts {
				edges = append(edges, edge{source: source, target: target, by: "signal", place: each.place, sure: each.enters.sure})
			}
		}
	}
	return edges
}

// afterRetries returns the state of your own that a Flow goes to when its last
// attempt failed.
func (r *rules) afterRetries(flow *workflow, state string) (string, place) {
	handler := flow.handlers[state]
	if handler.policy != nil {
		for _, retry := range r.setting(*handler.policy, "Retry").values {
			return r.exhaustedTo(retry), handler.place
		}
	}
	target := ""
	for _, rule := range r.flows.rules {
		if rule.flow != flow && (rule.flowType == "" || rule.flowType != flow.flowType) {
			continue
		}
		if rule.state == state {
			return rule.target, handler.place
		}
		if rule.state == "" {
			target = rule.target
		}
	}
	return target, handler.place
}

func (r *rules) known(state string) known {
	if found, ok := r.knownStates[state]; ok {
		return found
	}
	var found known
	for _, each := range r.edges {
		if each.source == state {
			found.next = append(found.next, each)
		}
	}
	isUnread, raises := false, false
	ends := map[string]bool{}
	for _, reading := range r.readings {
		maps.Copy(ends, reading.ends[state])
		isHere := func(one at) bool { return one.state == state }
		isUnread = isUnread || reading.byHand[state] || slices.ContainsFunc(reading.computed, isHere) ||
			slices.ContainsFunc(reading.unread, isHere)
		raises = raises || reading.raises[state]
	}
	for _, end := range []string{completed, failed, retried, released} {
		if ends[end] {
			found.ends = append(found.ends, end)
		}
	}
	// A state without a handler is left by what can be read, or by something else.
	isWaiting := !r.handled[state] && reserved[state] == ""
	found.isWhole = !isUnread && (!isWaiting || len(found.next) > 0)
	found.mayEnd = len(ends) > 0 || raises || isUnread || isWaiting || reserved[state] != ""
	r.knownStates[state] = found
	return found
}

// reach returns every state that a Flow can come to from these.
func (r *rules) reach(start []string, more []edge) map[string]bool {
	reached := map[string]bool{}
	waiting := slices.Clone(start)
	for len(waiting) > 0 {
		state := waiting[len(waiting)-1]
		waiting = waiting[:len(waiting)-1]
		if reached[state] {
			continue
		}
		reached[state] = true
		for _, each := range r.known(state).next {
			waiting = append(waiting, each.target)
		}
		for _, each := range more {
			if each.source == state {
				waiting = append(waiting, each.target)
			}
		}
	}
	return reached
}

// comesAgain is true when a Flow can leave a state and come back to it.
func (r *rules) comesAgain(state string) bool {
	var ways []string
	for _, each := range r.known(state).next {
		// A step that is stored moves the Flow on. It does not run once more from
		// there.
		if each.by != "step" || each.target != state {
			ways = append(ways, each.target)
		}
	}
	return r.reach(ways, nil)[state]
}

// lineOf orders states as their handlers are in the code.
func (r *rules) lineOf(state string) token.Pos {
	if handler := r.flow.handlers[state]; handler != nil {
		return handler.place.at
	}
	return token.Pos(int(^uint(0) >> 1))
}

func (r *rules) byLine(states map[string]bool) []string {
	return slices.SortedFunc(maps.Keys(states), func(a, b string) int {
		return cmp.Or(cmp.Compare(r.lineOf(a), r.lineOf(b)), strings.Compare(a, b))
	})
}

// What other code says about a state

// needsHandler is true when nothing in the files handles a state, or moves Flows
// out of it.
func (r *rules) needsHandler(state string) bool {
	if r.handled[state] || r.external[state] {
		return false
	}
	names := func(of *names) bool { return of != nil && slices.Contains(of.texts, state) }
	return !slices.ContainsFunc(r.flows.signals, func(each signal) bool { return names(each.leaves) }) &&
		!slices.ContainsFunc(r.aboutType(r.flows.claimed), func(each mention) bool { return names(each.states) }) &&
		!slices.ContainsFunc(r.flows.workflows, func(each *workflow) bool {
			return !each.madeHere && each.handlers[state] != nil
		})
}

// aboutType returns what other code says about Flows of this type. A call with a
// type and a state that both cannot be read counts only in the same file.
// Elsewhere it would make every workflow doubtful, and it is nearly always about
// something else.
func (r *rules) aboutType(mentions []mention) []mention {
	var found []mention
	for _, each := range mentions {
		isAny := each.flowType == "" || r.flow.flowType == ""
		if each.states == nil && isAny {
			isAny = each.file == r.flow.place.file
		}
		if isAny || each.flowType == r.flow.flowType {
			found = append(found, each)
		}
	}
	return found
}

// isAllRead says whether a handler or a signal for a state that is not found is
// really not there.
func (r *rules) isAllRead(state string, edges []edge) bool {
	for _, each := range r.family() {
		if len(each.unread) > 0 {
			return false
		}
	}
	type doubt struct {
		file        *sourceFile
		isAboutThis bool
	}
	var doubts []doubt
	for _, each := range r.flows.signals {
		if each.leaves == nil {
			doubts = append(doubts, doubt{each.place.file, false})
		}
	}
	for _, each := range r.aboutType(r.flows.claimed) {
		if each.states == nil {
			doubts = append(doubts, doubt{each.file, each.flowType != ""})
		}
	}
	for _, each := range r.flows.workflows {
		if !each.madeHere && len(each.handlers) == 0 {
			doubts = append(doubts, doubt{each.place.file, false})
		}
	}
	// Code elsewhere that takes any state is about this one only when something
	// names it.
	isNamed := len(doubts) > 0 && r.isNamedElsewhere(state, edges)
	return !slices.ContainsFunc(doubts, func(each doubt) bool {
		return isNamed || each.isAboutThis || each.file == r.flow.place.file
	})
}

func (r *rules) isNamedElsewhere(state string, edges []edge) bool {
	here := []ast.Node{r.flow.place.node}
	for _, each := range edges {
		here = append(here, each.place.node)
	}
	found := false
	for _, file := range r.files {
		ast.Inspect(file.tree, func(node ast.Node) bool {
			if node == nil || found || slices.Contains(here, node) {
				return false
			}
			if each, ok := node.(*ast.BasicLit); ok && each.Kind == token.STRING {
				given := constant.MakeFromLiteral(each.Value, each.Kind, 0)
				found = given.Kind() == constant.String && constant.StringVal(given) == state
			}
			return !found
		})
	}
	return found
}
