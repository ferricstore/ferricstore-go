package check

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// step is a way on from a state, for the overview.
type step struct {
	State string `json:"state"`
	By    string `json:"by"`
}

// stateView is a state in the overview.
type stateView struct {
	State string   `json:"state"`
	Line  *int     `json:"line"`
	Next  []step   `json:"next"`
	Ends  []string `json:"ends"`
	Reads bool     `json:"reads"`
	// Reached is nil when nobody can say that.
	Reached *bool  `json:"reached"`
	Note    string `json:"note"`
}

// workflowView is a workflow in the overview.
type workflowView struct {
	Workflow     string      `json:"workflow"`
	File         string      `json:"file"`
	Line         int         `json:"line"`
	InitialState *string     `json:"initial_state"`
	Complete     bool        `json:"complete"`
	States       []stateView `json:"states"`
}

// view describes the workflow: every state, and what follows it.
func (r *rules) view() workflowView {
	flow := r.flow
	made := workflowView{
		Workflow: flow.name, File: flow.place.file.label, Line: r.line(flow.place.at),
		Complete: len(flow.unread) == 0, States: []stateView{},
	}
	var order []string
	if flow.first != nil {
		made.InitialState = &flow.first.texts[0]
		if flow.handlers[*made.InitialState] != nil {
			order = r.visit(*made.InitialState, order)
		}
	}
	for _, state := range flow.order {
		order = r.visit(state, order)
	}
	unreached, isKnown := r.unreached(nil)
	for _, state := range order {
		made.States = append(made.States, r.stateView(state, unreached, isKnown))
	}
	return made
}

func (r *rules) visit(state string, order []string) []string {
	waiting := []string{state}
	for len(waiting) > 0 {
		current := waiting[len(waiting)-1]
		waiting = waiting[:len(waiting)-1]
		if slices.Contains(order, current) || reserved[current] != "" {
			continue
		}
		order = append(order, current)
		for _, each := range slices.Backward(r.known(current).next) {
			waiting = append(waiting, each.target)
		}
	}
	return order
}

func (r *rules) stateView(state string, unreached map[string]bool, isKnown bool) stateView {
	known := r.known(state)
	isHere := func(one at) bool { return one.state == state }
	made := stateView{
		State: state, Next: []step{}, Ends: append([]string{}, known.ends...),
		Reads: !slices.ContainsFunc(r.own.computed, isHere) && !slices.ContainsFunc(r.own.unread, isHere),
	}
	for _, each := range known.next {
		if one := (step{each.target, each.by}); !slices.Contains(made.Next, one) {
			made.Next = append(made.Next, one)
		}
	}
	if handler := r.flow.handlers[state]; handler != nil {
		line := r.line(handler.place.at)
		made.Line = &line
	}
	if isKnown {
		isReached := !unreached[state]
		made.Reached = &isReached
	}
	if !r.handled[state] {
		made.Note = r.whyNoHandler(state, known)
	}
	return made
}

func (r *rules) whyNoHandler(state string, known known) string {
	leavesBy := func(way string) bool {
		return slices.ContainsFunc(known.next, func(each edge) bool { return each.by == way })
	}
	switch {
	case leavesBy(children):
		return "waits for its children"
	case leavesBy("signal"):
		return "a signal moves it on"
	case r.external[state]:
		return "external"
	}
	return "nothing here moves it on"
}

// asJSON writes the result as one JSON object.
func (r *report) asJSON() (string, error) {
	var written strings.Builder
	encoder := json.NewEncoder(&written)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	err := encoder.Encode(struct {
		Workflows   int            `json:"workflows"`
		Errors      int            `json:"errors"`
		Suppressed  int            `json:"suppressed"`
		NotChecked  int            `json:"not_checked"`
		Unread      []notRead      `json:"unread"`
		Diagnostics []diagnostic   `json:"diagnostics"`
		Graph       []workflowView `json:"graph"`
	}{
		len(r.views), r.count(isWrong), r.suppressed, len(r.unread), append([]notRead{}, r.unread...),
		append([]diagnostic{}, r.diagnostics...), append([]workflowView{}, r.views...),
	})
	return written.String(), err
}

// asText writes each workflow, what is wrong, and a line of totals.
func (r *report) asText() string {
	var written strings.Builder
	line := func(format string, parts ...any) { fmt.Fprintf(&written, format+"\n", parts...) }
	for _, view := range r.views {
		line("%s (%s:%d)", view.Workflow, view.File, view.Line)
		for _, state := range view.States {
			line("  %s%s%s", state.State, state.ways(), state.notes())
		}
		if !view.Complete {
			line("  ... and states, or handlers, that cannot be read")
		}
		line("")
	}
	for _, each := range r.diagnostics {
		line("%s:%d: %s %s: %s", each.File, each.Line, each.Severity, each.Code, each.Message)
		line("  why: %s", each.Why)
		line("  fix: %s", each.Fix)
		line("")
	}
	if len(r.unread) > 0 {
		line("not checked, because it cannot be read before the program runs:")
		for _, each := range r.unread {
			line("  %s:%d: %s", each.File, each.Line, each.What)
		}
		line("")
	}
	if len(r.views) == 0 {
		line("no workflow found in %s: nothing was checked", count(r.files, "file"))
		return written.String()
	}
	line("%s, %s, %s, %s, %d suppressed, %d not checked", count(len(r.views), "workflow"), count(r.count(isWrong), "error"),
		count(r.count(isDoubtful), "warning"), count(r.count(isRecommended), "recommendation"), r.suppressed, len(r.unread))
	return written.String()
}

func (s stateView) ways() string {
	var ways []string
	for _, each := range s.Next {
		if !slices.Contains(ways, each.State) {
			ways = append(ways, each.State)
		}
	}
	ways = append(ways, s.Ends...)
	if !s.Reads {
		ways = append(ways, "?")
	}
	if len(ways) == 0 {
		return ""
	}
	return " -> " + strings.Join(ways, " | ")
}

func (s stateView) notes() string {
	var notes []string
	if s.Note != "" {
		notes = append(notes, "no handler: "+s.Note)
	} else if s.Reached != nil && !*s.Reached {
		notes = append(notes, "never reached")
	}
	if !s.Reads {
		notes = append(notes, "not all of it can be read")
	}
	if len(notes) == 0 {
		return ""
	}
	return "  (" + strings.Join(notes, "; ") + ")"
}

func count(number int, name string) string {
	if number != 1 {
		name += "s"
	}
	return fmt.Sprintf("%d %s", number, name)
}
