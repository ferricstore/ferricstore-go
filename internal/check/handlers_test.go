package check

import (
	"strings"
	"testing"
)

// orders is a workflow whose first state does what a test says.
func orders(body string, more ...string) string {
	return `
func main() {
	orders := flows.Workflow("order", "charge")
	orders.State("charge", func(ctx context.Context, w W) (Outcome, error) {
` + body + `
	})
	orders.State("ship", func(ctx context.Context, w W) (Outcome, error) {
		return ferricstore.CompleteWith(nil), nil
	})
` + strings.Join(more, "\n") + `
}
`
}

const typo = `return ferricstore.TransitionTo("shipp", nil), nil`

// FLOW001: a state without a handler

func TestATargetWithoutAHandlerIsAnError(t *testing.T) {
	result := checkCode(t, orders(typo))
	// Only the typo is told, not that "ship" is never reached: that is the same
	// mistake.
	one := result.only("FLOW001 error charge")
	result.isAt(one, "shipp")
	if one.Workflow != "order" || one.File != "app/main.go" {
		t.Errorf("wrong place: %+v", one)
	}
	contains(t, one.Message, `"shipp"`)
	// Whoever corrects it must also hear that a state may wait on purpose.
	contains(t, one.Fix, `write "ship"`, "// flow: external")
}

func TestAWorkflowThatFitsTogetherIsSilent(t *testing.T) {
	checkCode(t, orders(`
		switch w.Payload() {
		case "busy":
			return ferricstore.RetryWith("busy"), nil
		case "declined":
			return ferricstore.FailWith("declined"), nil
		}
		return ferricstore.TransitionTo("ship", nil), nil`)).
		finds().goes(map[string]string{"charge": "ship | failed | retry", "ship": "completed"})
}

const waiting = `
func main() {
	refunds := flows.Workflow("refund", "ask")
	refunds.State("ask", func(ctx context.Context, w W) (Outcome, error) {
		return ferricstore.TransitionTo("waiting", nil), nil
	})
	refunds.State("pay", func(ctx context.Context, w W) (Outcome, error) {
		return ferricstore.CompleteWith(nil), nil
	})
}
`

func signalling(options string) string {
	return waiting + `
func approve(ctx context.Context, id, where, to string) error {
	_, err := client.Signal(ctx, ferricstore.SignalOptions{ID: id, Signal: "yes", ` + options + `})
	return err
}
`
}

func TestAStateThatASignalLeavesNeedsNoHandler(t *testing.T) {
	checkCode(t, signalling(`IfStates: []string{"waiting", "late"}, TransitionTo: "pay"`)).
		finds().goes(map[string]string{"waiting": "pay"})
}

func TestASignalForAnotherStateDoesNotHelp(t *testing.T) {
	checkCode(t, signalling(`IfStates: []string{"asked"}, TransitionTo: "pay"`)).finds("FLOW001 error ask")
}

func TestASignalThatOnlyLeavesANoteDoesNotHelp(t *testing.T) {
	checkCode(t, signalling(`IfStates: []string{"waiting"}`)).finds("FLOW001 error ask")
}

func TestASignalThatCannotBeReadMakesItAWarning(t *testing.T) {
	checkCode(t, signalling(`IfStates: []string{where}, TransitionTo: to`)).finds("FLOW001 warning ask")
}

func TestAGeneralSignalFunctionMattersOnlyForTheStatesItMayGet(t *testing.T) {
	web := strings.ReplaceAll(prelude, "main\n", "web\n") + `
func Move(ctx context.Context, client *ferricstore.Client, id, where, to string) {
	client.Signal(ctx, ferricstore.SignalOptions{ID: id, Signal: "moved", IfStates: []string{where}, TransitionTo: to})
}
`
	files := map[string]string{"app/main.go": source(waiting), "web/web.go": web}
	// Nothing in the files names the state "waiting", so nothing gives it to that
	// function.
	checkFiles(t, files).finds("FLOW001 error ask")
	files["web/names.go"] = "package web\n\nvar Names = []string{\"waiting\"}\n"
	checkFilesAgain(t, files).finds("FLOW001 warning ask")
}

func TestASignalToAStateThatNothingHandles(t *testing.T) {
	// It may be for a Flow of another program that has a state of this name.
	one := checkCode(t, signalling(`IfStates: []string{"waiting"}, TransitionTo: "payy"`)).only("FLOW001 warning waiting")
	contains(t, one.Message, `"payy"`)
}

func TestExternalStatesAreNamedInTheCommandOrInTheCode(t *testing.T) {
	// Where the Flow goes from "waiting" is not known, so nobody can say that "pay"
	// is not reached.
	checkCode(t, waiting, "waiting").finds()
	checkAgain(t, strings.ReplaceAll(waiting, `"waiting", nil), nil`,
		`"waiting", nil), nil // flow: external`)).finds()
}

func TestAStateThatYourOwnLoopClaimsHasAHandler(t *testing.T) {
	checkCode(t, waiting+`
func robot(ctx context.Context) {
	client.ClaimDue(ctx, ferricstore.ClaimDueOptions{Type: "refund", State: "waiting", Worker: "robot"})
}`).finds()
	checkAgain(t, waiting+`
func robot(ctx context.Context) {
	client.ClaimDue(ctx, ferricstore.ClaimDueOptions{Type: "other", State: "waiting", Worker: "robot"})
}`).finds("FLOW001 error ask")
}

func TestTheServerRefusesAMoveToOneOfItsOwnStates(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"completed", "failed", "cancelled", "running"} {
		for _, line := range []string{
			`return ferricstore.TransitionTo("` + state + `", nil), nil`,
			"step, err := w.Advance(ctx, \"" + state + "\")\nreturn step, err",
		} {
			t.Run(state, func(t *testing.T) {
				one := checkCode(t, orders(line, `_ = func(ctx context.Context) {
					client.Create(ctx, ferricstore.CreateOptions{ID: "a", Type: "order", State: "ship"}) }`)).only("FLOW001 error charge")
				contains(t, one.Message, "refuses")
				contains(t, one.Fix, "write ")
			})
		}
	}
}

const photos = `
func main() {
	photos := flows.Workflow("photo", "split").
		State("split", func(ctx context.Context, w W) (Outcome, error) {
			return ferricstore.WaitForChildren(nil, ferricstore.WaitForChildrenOptions{
				WaitState: "resizing", Success: "publish", Failure: "FAILURE",
			}), nil
		}).
		State("publish", func(ctx context.Context, w W) (Outcome, error) {
			return ferricstore.CompleteWith(nil), nil
		})
	_ = photos
}
`

func TestChildrenMayEndTheirParent(t *testing.T) {
	checkCode(t, strings.ReplaceAll(photos, "FAILURE", "failed")).
		finds().goes(map[string]string{"split": "resizing", "resizing": "publish | failed", "publish": "completed"})
}

func TestChildrenThatLeadToAStateWithoutAHandler(t *testing.T) {
	result := checkCode(t, strings.ReplaceAll(photos, "FAILURE", "give_up"))
	one := result.only("FLOW001 error resizing")
	contains(t, one.Message, `"give_up"`)
}

func TestTheStateAfterAFailedChildCountsOnlyWhenAFlowCanComeThere(t *testing.T) {
	t.Parallel()
	const lost = "FLOW001 error resizing"
	for options, codes := range map[string][]string{
		`OnChildFailed: "ignore"`:                  nil,
		`OnChildFailed: "ignore", Wait: "all"`:     nil,
		`OnChildFailed: "fail_parent"`:             {lost},
		`OnChildFailed: "ignore", Wait: "any"`:     {lost}, // When every child failed.
		`OnChildFailed: setting()`:                 {lost},
		`OnChildFailed: "ignore", Wait: setting()`: {lost},
	} {
		t.Run(options, func(t *testing.T) {
			code := strings.ReplaceAll(photos, `"FAILURE",`, `"lost", `+options+",")
			checkCode(t, code+"\nvar setting func() string").finds(codes...)
		})
	}
}

func TestEveryWayToMakeATransition(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{
		"struct":    `return ferricstore.TransitionResult{ToState: "shipp"}, nil`,
		"pointer":   `return &ferricstore.TransitionResult{ToState: "shipp"}, nil`,
		"variable":  "next := ferricstore.TransitionTo(\"shipp\", nil)\nnext.Payload = 1\nreturn next, nil",
		"declared":  "var next ferricstore.TransitionResult\nnext.ToState = \"shipp\"\nreturn next, nil",
		"interface": "var next Outcome = ferricstore.TransitionTo(\"shipp\", nil)\nreturn next, nil",
		"converted": `return Outcome(ferricstore.TransitionTo("shipp", nil)), nil`,
		"function":  "return func() Outcome { return ferricstore.TransitionTo(\"shipp\", nil) }(), nil",
		"error":     "next, err := ferricstore.TransitionTo(\"shipp\", nil), error(nil)\nreturn next, err",
	} {
		t.Run(name, func(t *testing.T) { checkCode(t, orders(body)).finds("FLOW001 error charge") })
	}
}

func TestMovesOfTheClientAreSomethingElse(t *testing.T) {
	checkCode(t, orders(`
		client.Transition(ctx, ferricstore.TransitionOptions{ID: w.ID(), FromState: "charge", ToState: "shipp"})
		return nil, context.Canceled`)).finds()
}

func TestNamesOfStatesMayBeConstants(t *testing.T) {
	states := "package states\n\ntype State string\n\nconst (\n\tCharge = \"charge\"\n\tShip State = \"ship\"\n)\n"
	code := `import "example.com/shop/states"
const pack = "pack"
const parts = pack + "_parts"
func main() {
	orders := flows.Workflow("order", states.Charge)
	orders.State(states.Charge, func(ctx context.Context, w W) (Outcome, error) { return ferricstore.TransitionTo(pack, nil), nil })
	orders.State("pack", func(ctx context.Context, w W) (Outcome, error) { return ferricstore.TransitionTo(parts, nil), nil })
	orders.State("pack_parts", func(ctx context.Context, w W) (Outcome, error) {
		return ferricstore.TransitionTo(string(states.Ship), nil), nil
	})
}`
	one := checkFiles(t, map[string]string{"states/states.go": states, "app/main.go": source(code)}).only("FLOW001 error pack_parts")
	contains(t, one.Message, `"ship"`)
}

func TestTwoProgramsMayShareTheStatesOfAType(t *testing.T) {
	part := func(state, next string) string {
		return source(`
func main() {
	flows.Workflow("order", "charge").State("` + state + `", func(ctx context.Context, w W) (Outcome, error) {
		return ` + next + `, nil
	})
}`)
	}
	checkFiles(t, map[string]string{
		"cashier/main.go": part("charge", `ferricstore.TransitionTo("ship", nil)`),
		"packer/main.go":  part("ship", `ferricstore.CompleteWith(nil)`),
	}).finds()
}

func TestTwoWorkflowsMayHaveTheSameName(t *testing.T) {
	result := checkCode(t, `
func first() {
	wf := flows.Workflow("a", "one")
	wf.State("one", func(ctx context.Context, w W) (Outcome, error) { return ferricstore.TransitionTo("two", nil), nil })
	wf.State("two", func(ctx context.Context, w W) (Outcome, error) { return ferricstore.CompleteWith(nil), nil })
}
func second() {
	wf := flows.Workflow("b", "other")
	wf.State("other", func(ctx context.Context, w W) (Outcome, error) { return ferricstore.CompleteWith(nil), nil })
}`).finds()
	if len(result.report.views) != 2 {
		t.Errorf("%d workflows", len(result.report.views))
	}
}

func TestEveryWayToRegisterAHandler(t *testing.T) {
	result := checkCode(t, `
func nowhere(ctx context.Context, w W) (Outcome, error) { return ferricstore.TransitionTo("nowhere", nil), nil }

type app struct{ jobs *ferricstore.Workflow }

func (a *app) one(ctx context.Context, w W) (Outcome, error) { return ferricstore.TransitionTo("nowhere", nil), nil }

func (a *app) register() { a.jobs.State("one", a.one) }

type maker struct{ to string }

func (m maker) handler() ferricstore.WorkflowHandler {
	return func(ctx context.Context, w W) (Outcome, error) { return ferricstore.TransitionTo(m.to, nil), nil }
}

func logged(next ferricstore.WorkflowHandler) ferricstore.WorkflowHandler {
	return func(ctx context.Context, w W) (Outcome, error) { println(w.ID()); return next(ctx, w) }
}

func made() *ferricstore.Workflow { return flows.Workflow("made", "one") }

func main() {
	flows.Workflow("function", "one").State("one", nowhere)
	a := &app{jobs: flows.Workflow("method", "one")}
	a.register()
	flows.Workflow("closure", "one").State("one", maker{to: "nowhere"}.handler())
	flows.Workflow("wrapped", "one").State("one", logged(nowhere))
	var handler ferricstore.WorkflowHandler = nowhere
	flows.Workflow("variable", "one").State("one", handler)
	made().State("one", nowhere)
	flows.Workflow("converted", "one").State("one", ferricstore.WorkflowHandler(nowhere))
	for state, handler := range map[string]ferricstore.WorkflowHandler{"one": nowhere} {
		flows.Workflow("table", "one").State(state, handler)
	}
}`)
	told := map[string]bool{}
	for _, each := range result.report.diagnostics {
		if each.Code != "FLOW001" || each.Severity != isWrong {
			t.Errorf("unexpected %+v", each)
		}
		told[each.Workflow] = true
	}
	for _, view := range result.report.views {
		if len(view.States) != 2 || !view.Complete {
			t.Errorf("wrong states of %q: %+v", view.Workflow, view.States)
		}
	}
	// Those that share the function share its line: that is told once for each
	// message.
	if len(result.report.views) != 8 || len(told) == 0 {
		t.Errorf("%d workflows, told %v", len(result.report.views), told)
	}
	result.notChecked(0)
}

func TestATableOfStructsIsRead(t *testing.T) {
	checkCode(t, `
func done(ctx context.Context, w W) (Outcome, error) { return ferricstore.CompleteWith(nil), nil }
func next(ctx context.Context, w W) (Outcome, error) { return ferricstore.TransitionTo("ship", nil), nil }

var table = []struct { state string; run ferricstore.WorkflowHandler }{{"charge", next}, {state: "ship", run: done}}

func main() {
	orders := flows.Workflow("order", "charge")
	for _, each := range table {
		orders.State(each.state, each.run)
	}
}`).finds().goes(map[string]string{"charge": "ship", "ship": "completed"}).notChecked(0)
}

func TestHandlersWithNamesThatCannotBeReadMakeItAWarning(t *testing.T) {
	checkCode(t, `
func add(handlers map[string]ferricstore.WorkflowHandler) {
	orders := flows.Workflow("order", "charge")
	orders.State("charge", func(ctx context.Context, w W) (Outcome, error) { return ferricstore.TransitionTo("ship", nil), nil })
	for name, handler := range handlers {
		orders.State(name, handler)
	}
}`).finds("FLOW001 warning charge").notChecked(1)
}

const parts = `
func ship(ctx context.Context, w W) (Outcome, error) { return ferricstore.CompleteWith(nil), nil }

func addShipping(workflow *ferricstore.Workflow) { workflow.State("ship", ship) }

func addAll(workflow *ferricstore.Workflow) { addShipping(workflow) }

func main() {
	orders := flows.Workflow("order", "charge")
	returns := flows.Workflow("return", "ship")
	orders.State("charge", func(ctx context.Context, w W) (Outcome, error) { return ferricstore.TransitionTo("ship", nil), nil })
	addAll(orders)
	addShipping(returns)
}`

func TestAWorkflowMayBeGivenToFunctionsThatAddHandlers(t *testing.T) {
	checkCode(t, parts).finds().goes(map[string]string{"charge": "ship", "ship": "completed"}).notChecked(0)
	checkAgain(t, strings.ReplaceAll(parts, `State("ship"`, `State("shipping"`)).
		finds("FLOW002 error ship", "FLOW001 error charge")
}

func TestAPartOfAWorkflowFromElsewhere(t *testing.T) {
	result := checkCode(t, `import "example.com/elsewhere"
func main() {
	workflow := elsewhere.Workflow()
	workflow.State("one", func(ctx context.Context, w W) (Outcome, error) { return ferricstore.TransitionTo("two", nil), nil })
	workflow.State("other", func(ctx context.Context, w W) (Outcome, error) { return ferricstore.CompleteWith(nil), nil })
}`).finds("FLOW001 warning one").notChecked(1)
	contains(t, result.report.unread[0].What, "which workflow this is")
}

func TestASignalToAStateOfTheServerIsAnError(t *testing.T) {
	one := checkCode(t, signalling(`IfStates: []string{"waiting"}, TransitionTo: "cancelled"`)).
		finds("FLOW004 warning pay", "FLOW001 error waiting").report.diagnostics[1]
	contains(t, one.Message, "refuses")
}

func TestANameThatMayBeOneOfTheServerIsAWarning(t *testing.T) {
	checkCode(t, `var ends = map[string]string{"yes": "ship", "no": "completed"}`+orders(`
		return ferricstore.TransitionTo(ends[w.Type()], nil), nil`)).finds("FLOW001 warning charge")
}

func TestAWaitWithATimeLimitNeedsAHandler(t *testing.T) {
	for _, body := range []string{
		"next := ferricstore.TransitionTo(\"waiting\", nil)\nnext.RunAtMS = 5\nreturn next, nil",
		`return ferricstore.TransitionResult{ToState: "waiting", RunAtMS: 5}, nil`,
	} {
		one := checkAgain(t, strings.ReplaceAll(waiting,
			`return ferricstore.TransitionTo("waiting", nil), nil`, body)).only("FLOW001 error ask")
		contains(t, one.Fix, "when the time has come")
		lacks(t, one.Fix, "external")
	}
}

// FLOW002: the state a Flow starts in

func TestAFirstStateWithoutAHandler(t *testing.T) {
	code := strings.Replace(orders("return ferricstore.CompleteWith(nil), nil"), `"order", "charge"`, `"order", "chrage"`, 1)
	result := checkCode(t, code)
	one := result.only("FLOW002 error chrage")
	result.isAt(one, "chrage")
	contains(t, one.Fix, `write "charge"`)
}

func TestAFlowStartsInQueuedWhenNothingIsSaid(t *testing.T) {
	code := `
func main() {
	flows.Workflow("order", "").State("STATE", func(ctx context.Context, w W) (Outcome, error) {
		return ferricstore.CompleteWith(nil), nil
	})
}`
	one := checkCode(t, strings.ReplaceAll(code, "STATE", "charge")).only("FLOW002 error queued")
	contains(t, one.Message, `"queued"`)
	contains(t, one.Fix, `"charge"`)
	checkAgain(t, strings.ReplaceAll(code, "STATE", "queued")).finds()
}

func TestAFirstStateMayWaitForASignal(t *testing.T) {
	checkCode(t, `
func main() {
	orders := flows.Workflow("order", "unpaid")
	orders.State("ship", func(ctx context.Context, w W) (Outcome, error) { return ferricstore.CompleteWith(nil), nil })
	client.Signal(context.Background(), ferricstore.SignalOptions{ID: "order-1", IfStates: []string{"unpaid"}, TransitionTo: "ship"})
}`).finds()
}

func TestAProgramThatOnlyStartsFlowsNeedsNoHandlers(t *testing.T) {
	result := checkCode(t, `
func main() {
	orders := flows.Workflow("order", "charge")
	orders.Start(context.Background(), "order-1", nil, ferricstore.CreateOptions{})
}`).finds()
	contains(t, result.report.asText(), "no workflow found in 1 file: nothing was checked")
}

func TestChildrenStartInQueuedUnlessTheirSpecSaysMore(t *testing.T) {
	code := `
func main() {
	films := flows.Workflow("film", "start")
	scenes := flows.Workflow("scene", "render")
	films.State("start", func(ctx context.Context, w W) (Outcome, error) {
		return ferricstore.WaitForChildren([]ferricstore.ChildSpec{{ID: w.ID() + ":1", Type: "scene"}},
			ferricstore.WaitForChildrenOptions{WaitState: "rendering", Success: "join", Failure: "join"}), nil
	})
	films.State("join", func(ctx context.Context, w W) (Outcome, error) { return ferricstore.CompleteWith(nil), nil })
	scenes.State("render", func(ctx context.Context, w W) (Outcome, error) { return ferricstore.CompleteWith(nil), nil })
}`
	one := checkCode(t, code).only("FLOW002 error queued")
	contains(t, one.Message, "children", `"scene"`)
	contains(t, one.Fix, `State: "render"`)
	again := func(old, new string) *checked {
		return checkAgain(t, strings.ReplaceAll(code, old, new))
	}
	again(`Type: "scene"`, `Type: "scene", State: "render"`).finds()
	again(`"render"`, `"queued"`).finds()
	again(`Type: "scene"`, `Type: w.Type()`).finds()
}
