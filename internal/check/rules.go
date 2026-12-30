package check

import (
	"cmp"
	"fmt"
	"go/ast"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// apply finds everything that is wrong with this workflow.
func (r *rules) apply() {
	r.missingHandlers()
	r.firstState()
	r.firstStateOfChildren()
	r.handlersOfTheServer()
	r.endlessLoops()
	r.unreachedStates()
	r.computedTargets()
	r.droppedOutcomes()
	r.emptyReturns()
}

// recommend finds what a second run of a handler would do twice.
func (r *rules) recommend(repeats *repeats) {
	hasPartitions := slices.ContainsFunc(r.starts(), func(each start) bool { return each.namesAPartition })
	for _, each := range repeats.find(r.own, facts{r.lineOf, r.comesAgain, hasPartitions}) {
		r.add(each.code, isRecommended, each.place, each.state, text{each.message, each.why, each.fix})
	}
}

func (r *rules) add(code, severity string, where place, state string, said text) {
	r.results.add(code, severity, where, r.flow.name, &state, said)
}

func severityOf(isSure bool) string {
	if isSure {
		return isWrong
	}
	return isDoubtful
}

// FLOW001 and FLOW002

func (r *rules) missingHandlers() {
	byTarget := map[string][]edge{}
	var order []string
	for _, each := range r.ownEdges() {
		isEndOfParent := each.by == children && endStates[each.target] != ""
		if each.by == "wait" || each.by == "retries" || isEndOfParent {
			continue
		}
		if byTarget[each.target] == nil {
			order = append(order, each.target)
		}
		byTarget[each.target] = append(byTarget[each.target], each)
	}
	for _, target := range order {
		edges := byTarget[target]
		isRefused := reserved[target] != ""
		first := slices.MinFunc(edges, func(a, b edge) int {
			bySure := 0
			if isRefused && a.sure != b.sure {
				bySure = 1
				if a.sure {
					bySure = -1
				}
			}
			return cmp.Or(bySure, strings.Compare(a.place.file.label, b.place.file.label), cmp.Compare(a.place.at, b.place.at))
		})
		if isRefused {
			r.refused(target, first)
		} else if r.needsHandler(target) {
			r.missing(target, first, edges)
		}
	}
}

// ownEdges returns the ways that this workflow opens itself, and those of signals
// that may be for it: a signal can be for another workflow with a state of the
// same name.
func (r *rules) ownEdges() []edge {
	left := map[string]bool{}
	for state := range r.flow.handlers {
		left[state] = true
	}
	for _, each := range r.own.edges {
		left[each.target] = true
	}
	found := slices.Clone(r.own.edges)
	for _, each := range r.edges {
		if each.by != "signal" || !left[each.source] {
			continue
		}
		// The server refuses its own states for every workflow.
		if reserved[each.target] == "" {
			if slices.ContainsFunc(r.flows.workflows, func(flow *workflow) bool { return flow.handlers[each.target] != nil }) {
				continue
			}
			each.sure = false
		}
		found = append(found, each)
	}
	return found
}

func (r *rules) refused(target string, one edge) {
	goes := "may go"
	if one.sure {
		goes = "goes"
	}
	r.add("FLOW001", severityOf(one.sure), one.place, one.source, text{
		fmt.Sprintf(`"%s" %s to "%s", which the server refuses`, one.source, goes, target),
		"only the server puts a Flow in this state, so the Flow is not moved",
		"write " + reserved[target],
	})
}

func (r *rules) missing(target string, one edge, edges []edge) {
	isSure := r.isAllRead(target, edges) && slices.ContainsFunc(edges, func(each edge) bool { return each.sure })
	lines := map[int]bool{}
	for _, each := range edges {
		if each.place.file == one.place.file {
			lines[r.line(each.place.at)] = true
		}
	}
	also := ""
	if others := slices.Sorted(maps.Keys(lines))[1:]; len(others) > 0 {
		texts := make([]string, len(others))
		for place, line := range others {
			texts[place] = strconv.Itoa(line)
		}
		also = " (also on line " + strings.Join(texts, ", ") + ")"
	}
	why := "no worker takes a Flow in this state, so it stays there"
	fix := r.advice(target)
	if one.by == "step" {
		why = "if the worker dies after this line, no other worker goes on with the Flow"
		fix = "add a handler for it that does what comes after this line"
	} else if !slices.ContainsFunc(edges, func(each edge) bool { return !each.waits }) {
		why = "no worker takes a Flow in this state, also not when the time has come"
		fix = r.meant(target) + "add a handler for it. It runs when the time has come, unless a signal moves the Flow before"
	}
	if !isSure {
		why += "; not all of the code can be read, so this may be right"
	}
	r.add("FLOW001", severityOf(isSure), one.place, one.source, text{
		fmt.Sprintf(`"%s" goes to "%s", which has no handler%s`, one.source, target, also), why, fix,
	})
}

func (r *rules) meant(state string) string {
	best, close := 0.8, ""
	for _, other := range slices.Sorted(maps.Keys(r.handled)) {
		if found := likeness(state, other); found >= best && (found > best || close == "") {
			best, close = found, other
		}
	}
	if close == "" {
		return ""
	}
	return fmt.Sprintf(`write "%s" if that is what you mean, or `, close)
}

func (r *rules) advice(state string) string {
	return r.meant(state) + "add a handler for it. If the Flow waits there on purpose, for a signal or another " +
		"program, add no handler, which would end the wait: mark the line with // flow: external"
}

func (r *rules) firstState() {
	if len(r.handled) == 0 {
		return
	}
	isTold := false
	for _, flow := range append(r.family(), r.starters...) {
		first := r.missingFirst(flow)
		if first == "" {
			continue
		}
		isTold = isTold || first == firstState && len(flow.handlers) > 0
		if flow == r.flow || slices.Contains(r.starters, flow) {
			r.firstMissing = true
			r.wrongFirst(flow, first)
		}
	}
	for _, each := range r.begins {
		if at := slices.IndexFunc(each.states.texts, r.needsHandler); at >= 0 && (each.isNamed || !isTold) {
			r.firstMissing = true
			r.wrongBegin(each, each.states.texts[at])
		}
	}
}

// missingFirst returns the state without a handler that Flows of a workflow start
// in, or "".
func (r *rules) missingFirst(flow *workflow) string {
	if flow.first == nil || !flow.madeHere || !r.usesFirst(flow) {
		return ""
	}
	if at := slices.IndexFunc(flow.first.texts, r.needsHandler); at >= 0 {
		return flow.first.texts[at]
	}
	return ""
}

// usesFirst is false when no Flow starts in the first state of a workflow, as far
// as the calls that start Flows can be read.
func (r *rules) usesFirst(flow *workflow) bool {
	starts := r.starts()
	uses := func(each start) bool { return !each.namesAState && (each.flow == flow || each.flow == nil) }
	own := slices.ContainsFunc(starts, func(each start) bool { return each.flow == flow })
	if len(flow.handlers) == 0 && len(flow.unread) == 0 { // It is there to start Flows.
		return own && slices.ContainsFunc(starts, func(each start) bool { return each.flow == flow && !each.namesAState }) ||
			!own && !flow.firstIsEmpty
	}
	return len(starts) == 0 || slices.ContainsFunc(starts, uses)
}

func (r *rules) wrongFirst(flow *workflow, first string) {
	said := text{
		fmt.Sprintf(`Flows start in "%s", which has no handler`, first),
		"no worker takes a new Flow, so nothing happens", r.advice(first),
	}
	if flow.firstIsEmpty {
		said.message = fmt.Sprintf(`no first state is given, so Flows start in "%s", with no handler`, first)
		said.fix = fmt.Sprintf(`give Workflow the first state, such as "%s"`, r.firstHandler())
	}
	isSure := flow.first.sure && r.isAllRead(first, []edge{{place: flow.place}})
	r.add("FLOW002", severityOf(isSure), flow.place, first, said)
}

func (r *rules) wrongBegin(one begin, state string) {
	said := text{
		fmt.Sprintf(`this starts a Flow of type "%s" in "%s", which has no handler`, one.flowType, state),
		"no worker takes it, so nothing happens", r.advice(state),
	}
	if one.isChild {
		said.message = fmt.Sprintf(`this child of type "%s" starts in "%s", which has no handler`, one.flowType, state)
		said.why = "no worker takes the child, and its parent waits for ever"
	}
	if !one.isNamed {
		said.fix = fmt.Sprintf(`name the state, State: "%s", or use Workflow.Start, which knows the first one`, r.begin())
	}
	isSure := one.states.sure && r.isAllRead(state, []edge{{place: one.place}})
	r.add("FLOW002", severityOf(isSure), one.place, state, said)
}

// begin returns the state with a handler that Flows start in, as far as anybody
// can tell.
func (r *rules) begin() string {
	for _, flow := range append(r.starters, r.flow) {
		if flow.first != nil && r.handled[flow.first.texts[0]] {
			return flow.first.texts[0]
		}
	}
	return r.firstHandler()
}

func (r *rules) firstHandler() string {
	for _, flow := range r.family() {
		if len(flow.order) > 0 {
			return flow.order[0]
		}
	}
	return ""
}

func (r *rules) firstStateOfChildren() {
	flow := r.flow
	if !r.flows.childTypes[flow.flowType] || len(flow.handlers) == 0 || !flow.madeHere || !r.needsHandler(firstState) ||
		flow.first != nil && slices.Contains(flow.first.texts, firstState) {
		return
	}
	begin := flow.order[0]
	if flow.first != nil {
		begin = flow.first.texts[0]
	}
	r.add("FLOW002", severityOf(r.isAllRead(firstState, nil)), flow.place, firstState, text{
		fmt.Sprintf(`children of type "%s" start in "%s", which has no handler`, flow.flowType, firstState),
		"a ChildSpec without a State starts there: the first state of a Workflow counts only for Start. No worker " +
			"takes the child, and its parent waits for ever",
		fmt.Sprintf(`set State: "%s" in the ChildSpec`, begin),
	})
}

// starts returns the calls that start Flows of this type.
func (r *rules) starts() []start {
	return slices.DeleteFunc(slices.Clone(r.flows.starts), func(each start) bool {
		if each.flow != nil {
			return each.flow != r.flow && !slices.Contains(r.starters, each.flow)
		}
		return each.flowType == "" || each.flowType != r.flow.flowType
	})
}

// FLOW003

func (r *rules) endlessLoops() {
	stuck := map[string]bool{}
	for state := range r.flow.handlers {
		stuck[state] = true
		for reached := range r.reach([]string{state}, nil) {
			if r.known(reached).mayEnd {
				delete(stuck, state)
			}
		}
	}
	told := map[string]bool{}
	for _, state := range r.byLine(stuck) {
		loop := r.reach([]string{state}, nil)
		// Only the loop itself is told, not the states that lead to it.
		leadsHere := true
		for other := range loop {
			leadsHere = leadsHere && r.reach([]string{other}, nil)[state]
		}
		if !told[state] && leadsHere {
			maps.Copy(told, loop)
			r.endlessLoop(state, loop)
		}
	}
}

func (r *rules) endlessLoop(state string, loop map[string]bool) {
	waits := slices.ContainsFunc(r.edges, func(each edge) bool { return each.waits && loop[each.source] })
	isDoubted := slices.ContainsFunc(r.flows.signals, func(each signal) bool { return each.leaves == nil })
	others := slices.DeleteFunc(r.byLine(loop), func(other string) bool { return other == state })
	said := text{
		fmt.Sprintf(`"%s" goes on for ever: it only leads back to itself`, state),
		"nothing in these states completes or fails the Flow",
		"return CompleteWith or FailWith when the work is done",
	}
	if len(others) > 0 {
		said.message = fmt.Sprintf(`"%s" goes on for ever: it only leads to %s and back`, state, quoted(others))
	}
	if waits {
		said.why += ", so it ends only when something outside ends it"
		said.fix += ". If it is meant to go on until it is cancelled, add // flow: ignore FLOW003"
	}
	r.add("FLOW003", severityOf(!waits && !isDoubted), r.flow.handlers[state].place, state, said)
}

// FLOW004

// entries returns the states a Flow can start in, or be put in. It is false when
// not all of them can be read.
func (r *rules) entries() (map[string]bool, bool) {
	flow := r.flow
	if flow.first == nil || len(flow.unread) > 0 || r.firstMissing {
		return nil, false
	}
	entries := map[string]bool{}
	sources := maps.Clone(r.handled)
	for _, each := range r.edges {
		sources[each.target] = true
	}
	for _, each := range append([]*workflow{flow}, r.starters...) {
		if each.first == nil {
			return nil, false
		}
		for _, state := range each.first.texts {
			// A worker may leave out where Flows start: another program starts them.
			if r.usesFirst(each) || !r.needsHandler(state) {
				entries[state], sources[state] = true, true
			}
		}
	}
	for _, each := range r.aboutType(r.flows.entered) {
		if each.states == nil {
			return nil, false
		}
		for _, state := range each.states.texts {
			if sources[state] {
				entries[state] = true
			}
		}
	}
	for _, each := range r.flows.signals {
		if each.enters == nil || each.leaves == nil {
			return nil, false
		}
		if !slices.ContainsFunc(each.leaves.texts, func(state string) bool { return sources[state] }) {
			for _, state := range each.enters.texts {
				entries[state] = true
			}
		}
	}
	return entries, true
}

// unreached returns the states with a handler that no Flow comes to. It is false
// when nobody can say.
func (r *rules) unreached(more []edge) (map[string]bool, bool) {
	entries, isKnown := r.entries()
	if !isKnown {
		return nil, false
	}
	reached := r.reach(slices.Collect(maps.Keys(entries)), more)
	for state := range reached {
		if !r.known(state).isWhole {
			return nil, false
		}
	}
	left := map[string]bool{}
	for state := range r.flow.handlers {
		if !reached[state] {
			left[state] = true
		}
	}
	return left, true
}

func (r *rules) handlersOfTheServer() {
	for _, state := range r.flow.order {
		if reserved[state] != "" {
			r.add("FLOW004", isDoubtful, r.flow.handlers[state].place, state, text{
				fmt.Sprintf(`the handler of "%s" never runs`, state),
				"only the server puts a Flow in this state, and no worker takes it from there",
				"give the state another name, and end the Flow there with CompleteWith or FailWith",
			})
		}
	}
}

func (r *rules) unreachedStates() {
	// A forgotten return is told by itself, not once more for each state after it.
	var meant []edge
	for _, each := range r.own.dropped {
		if each.outcome.targets != nil {
			for _, target := range each.outcome.targets.texts {
				meant = append(meant, edge{source: each.state, target: target})
			}
		}
	}
	waiting, _ := r.unreached(meant)
	for state := range reserved {
		delete(waiting, state)
	}
	for len(waiting) > 0 {
		order := r.byLine(waiting)
		state := order[0]
		for _, each := range order {
			if !slices.ContainsFunc(r.edges, func(way edge) bool {
				return way.target == each && waiting[way.source] && way.source != each
			}) {
				state = each
				break
			}
		}
		for reached := range r.reach([]string{state}, nil) {
			delete(waiting, reached)
		}
		r.add("FLOW004", isDoubtful, r.flow.handlers[state].place, state, text{
			fmt.Sprintf(`no Flow comes to "%s"`, state),
			fmt.Sprintf(`nothing leads there from "%s"`, r.begin()),
			"go to it from another state, or remove it when no Flow is in it any more",
		})
	}
}

// FLOW005, FLOW006 and FLOW007

func (r *rules) computedTargets() {
	for _, each := range r.own.computed {
		r.add("FLOW005", isDoubtful, each.place, each.state, text{
			fmt.Sprintf(`where "%s" goes cannot be read here`, each.state),
			"the name of the next state is computed, so nothing checks that it has a handler",
			"write the names out, for example with an if for each state",
		})
	}
}

func (r *rules) droppedOutcomes() {
	for _, each := range r.own.dropped {
		code := r.code(each.place.node)
		made := "calls " + code
		if each.place.node == each.outcome.node {
			made = "builds " + code
		}
		said := text{
			fmt.Sprintf(`"%s" %s but does not return it`, each.state, made),
			"only what a handler returns counts: this line does not move or end the Flow",
			"return " + code + r.andNoError(each.place.node),
		}
		if !each.sure {
			said.why += "; it returns something else later, so this may be right"
			said.fix += ", if that is the answer"
		}
		r.add("FLOW006", severityOf(each.sure), each.place, each.state, said)
	}
}

// andNoError is ", nil" for a call that gives only an outcome.
func (r *rules) andNoError(node ast.Node) string {
	if call, ok := node.(*ast.CallExpr); ok && outcomeType(r.info.TypeOf(call)) {
		return ", nil"
	}
	return ""
}

func (r *rules) emptyReturns() {
	for _, each := range r.own.empty {
		returns := "may return"
		if each.sure {
			returns = "returns"
		}
		r.add("FLOW007", severityOf(each.sure), each.place, each.state, text{
			fmt.Sprintf(`"%s" %s nil without an error`, each.state, returns),
			"nil says nothing about what comes next, so the worker fails the Flow for good",
			"return ferricstore.CompleteWith(nil), nil when the work is done, or an error to try again",
		})
	}
}
