package check

import (
	"cmp"
	"fmt"
	"go/ast"
	"go/token"
	"slices"
	"strings"
)

// A worker can die after it charged a card and before the Flow moved on, and the
// handler then runs again. This file finds what a second run would do twice. All
// of it is advice, because the code does not show what the other system does
// with a second call.

const dies = "if the worker dies after this and before the Flow moves on, the handler runs again"

// advice is one recommendation.
type advice struct {
	code              string
	place             place
	state             string
	message, why, fix string
}

// repeated is a call that is not safe to repeat, with every state in which the
// handlers make it.
type repeated struct {
	code      string
	made      *callMade
	service   *service
	statement *statement
	changing  ast.Expr
	inLoop    bool
	states    map[string]bool
}

// facts is what the graph of a workflow says about the keys of its handlers.
type facts struct {
	order         func(string) token.Pos
	comesAgain    func(string) bool
	hasPartitions bool
}

type repeats struct {
	*keys
	guards *guards
}

type repeatedKey struct {
	code string
	call *ast.CallExpr
}

// find gives one recommendation for each such call, however many states come
// there.
func (r *repeats) find(reading *reading, about facts) []advice {
	found := map[repeatedKey]*repeated{}
	var order []*repeated
	told := map[ast.Expr]*ast.CallExpr{}
	for _, each := range reading.order {
		made := reading.calls[each]
		by := r.guards.way(made.call, made.root, made.way)
		for _, one := range r.problems(made, by, told) {
			key := repeatedKey{one.code, made.call}
			if found[key] == nil {
				one.made, one.states = made, map[string]bool{}
				found[key] = &one
				order = append(order, &one)
			}
			for state := range made.states {
				found[key].states[state] = true
			}
			found[key].inLoop = found[key].inLoop || by.inLoop
		}
	}
	order = slices.DeleteFunc(order, func(each *repeated) bool { return len(each.states) == 0 })
	writer := &writer{r.program, about, order}
	return writer.advice()
}

func (r *repeats) problems(made *callMade, by way, told map[ast.Expr]*ast.CallExpr) []repeated {
	if by.once {
		return nil
	}
	var found []repeated
	if changing := r.whatChanges(made.call, made.scope); changing != nil {
		// What a caller made is told at the call that it is made for.
		if told[changing] == nil || told[changing] == made.call {
			told[changing] = made.call
			found = append(found, repeated{code: "FLOW102", changing: changing})
		}
	}
	if by.byEffect {
		return found
	}
	if service := r.withoutAKey(made.call, made.scope); service != nil {
		found = append(found, repeated{code: "FLOW101", service: service})
	}
	for _, each := range r.guards.sqlOf(made.call, made.scope) {
		addsARow := each.verb == "insert" && !each.keepsOneRow
		table := ""
		if addsARow {
			table = each.table
		}
		if each.change == "" && !addsARow {
			continue
		}
		if !r.guards.isOnce(made.call, made.root, table) {
			return append(found, repeated{code: "FLOW103", statement: &each})
		}
	}
	return found
}

// writer writes the advice. A key that does not fit the place would do harm of
// its own.
type writer struct {
	*program
	facts facts
	found []*repeated
}

func (w *writer) advice() []advice {
	var all []advice
	for _, each := range w.found {
		states := w.states(each)
		var message, why, fix string
		switch each.code {
		case "FLOW101":
			message, why, fix = w.call(each, states[0])
		case "FLOW102":
			message = fmt.Sprintf("%q makes an idempotency key with %s, which is another one on each run",
				states[0], w.code(each.changing))
			why = dies + " and sends another key, so the call counts as a new one"
			fix = "make the key of what stays the same: " + w.key(each, states[0])
		default:
			message, why, fix = w.change(each, states[0])
		}
		if len(states) > 1 {
			message += fmt.Sprintf(` (also in %s)`, quoted(states[1:]))
		}
		all = append(all, advice{
			each.code, w.place(each.made.call), states[0], message, why,
			strings.Join(append([]string{fix}, w.notes(each, states)...), ". "),
		})
	}
	return all
}

func quoted(texts []string) string {
	marked := make([]string, len(texts))
	for place, text := range texts {
		marked[place] = `"` + text + `"`
	}
	return strings.Join(marked, ", ")
}

func (w *writer) states(each *repeated) []string {
	var states []string
	for state := range each.states {
		states = append(states, state)
	}
	slices.SortFunc(states, func(a, b string) int {
		return cmp.Or(cmp.Compare(w.facts.order(a), w.facts.order(b)), strings.Compare(a, b))
	})
	return states
}

func (w *writer) context(each *repeated) string { return cmp.Or(each.made.context, "w") }

func (w *writer) key(each *repeated, state string) string {
	context := w.context(each)
	key := fmt.Sprintf(`%s.ID()+":%s"`, context, state)
	if w.facts.hasPartitions {
		key = context + `.PartitionKey()+":"+` + key
	}
	return key
}

func (w *writer) call(each *repeated, state string) (message, why, fix string) {
	name := w.code(each.made.call.Fun) + "(...)"
	key := w.key(each, state)
	reserve := fmt.Sprintf(`reserve it first with %s.Client.EffectReserve and IdempotencyKey: %s, call only when the `+
		`Decision is "reserved", and confirm it with EffectConfirm`, w.context(each), key)
	why = dies + " and " + each.service.again
	if each.service.takes == "" {
		return fmt.Sprintf("%q calls %s, which takes no idempotency key", state, name), why,
			reserve + ". When nobody knows whether the first one went out, you decide what is worse: twice or not at all"
	}
	fix = strings.Replace(each.service.takes, "KEY", key, 1)
	switch {
	case each.service.perhaps && strings.HasPrefix(fix, "make "):
		fix = "when the service knows such a key, " + fix + ". When it does not, " + reserve
	case each.service.perhaps:
		fix = "when the service knows such a key, send it: " + fix + ". When it does not, " + reserve
	default:
		fix = "send a key: " + fix
	}
	return fmt.Sprintf("%q calls %s without an idempotency key", state, name), why, fix
}

func (w *writer) change(each *repeated, state string) (message, why, fix string) {
	key := w.key(each, state)
	if each.statement.change != "" {
		return fmt.Sprintf("%q changes %s by an amount: %s", state, each.statement.table, each.statement.change),
			dies + " and changes it once more",
			"in the same transaction, first INSERT the key " + key + " into a table where it is unique, with " +
				"ON CONFLICT DO NOTHING, and make the change only when that added a row"
	}
	return fmt.Sprintf("can %q add a second row to %s? This INSERT has no conflict clause", state, each.statement.table),
		dies + ": it adds the row again, or fails on every run when a unique constraint forbids that",
		"save the key " + key + " with the row, in a column with a unique constraint, and add ON CONFLICT DO NOTHING"
}

// notes says what else the key has to say at this place.
func (w *writer) notes(each *repeated, states []string) []string {
	var notes []string
	if w.facts.comesAgain(states[0]) {
		notes = append(notes, fmt.Sprintf("A Flow can come to %q again: add the number of the round to the key, "+
			"counted in a value of the Flow, or the next round is taken for a repeat", states[0]))
	}
	if each.inLoop {
		notes = append(notes, "This runs in a loop: add what differs in each turn to the key, such as the id of the "+
			"item, unless the loop only tries again")
	}
	same := 0
	for _, other := range w.found {
		if other.code == "FLOW101" && other.states[states[0]] {
			same++
		}
	}
	if each.code == "FLOW101" && same > 1 {
		notes = append(notes, "This state makes more than one such call: give each a key of its own")
	}
	if len(states) > 1 {
		notes = append(notes, "More than one state comes here, and each state needs a key of its own")
	}
	if each.made.context == "" {
		notes = append(notes, "Make the key in the handler and hand it to this function")
	}
	return notes
}
