package check

import (
	"strings"
	"testing"
)

// single is a workflow with one state, "think", that does what a test says.
func single(body string, more ...string) string {
	return `
func main() {
	agent := flows.Workflow("agent", "think")
	agent.State("think", func(ctx context.Context, w W) (Outcome, error) {
` + body + `
	})
` + strings.Join(more, "\n") + `
}
`
}

func state(name, body string) string {
	return `agent.State("` + name + `", func(ctx context.Context, w W) (Outcome, error) { ` + body + ` })`
}

const (
	done  = `return ferricstore.CompleteWith(nil), nil`
	again = `return ferricstore.TransitionTo("think", nil), nil`
)

// FLOW003: no way to an end

func TestALoopThatNeverWaitsIsAnError(t *testing.T) {
	one := checkCode(t, `
func main() {
	agent := flows.Workflow("agent", "begin")
	agent.State("begin", func(ctx context.Context, w W) (Outcome, error) { return ferricstore.TransitionTo("think", nil), nil })
	`+state("think", `return ferricstore.TransitionTo("act", nil), nil`)+`
	`+state("act", again)+`
}`).only("FLOW003 error think")
	// One loop, one message, and none about "begin", which only leads there.
	contains(t, one.Message, `"act"`)
}

func TestALoopThatWaitsMayBeMeant(t *testing.T) {
	one := checkCode(t, single("next := ferricstore.TransitionTo(\"think\", nil)\nnext.RunAtMS = 5\nreturn next, nil")).
		only("FLOW003 warning think")
	contains(t, one.Fix, "// flow: ignore FLOW003")
}

func TestALoopWithAWayOut(t *testing.T) {
	t.Parallel()
	for name, out := range map[string]string{
		"complete":  done,
		"fail":      `return ferricstore.FailWith("no"), nil`,
		"retry":     `return ferricstore.RetryWith("later"), nil`,
		"release":   `return ferricstore.ReleaseWith("busy"), nil`,
		"error":     `return nil, context.Canceled`,
		"panic":     `panic("no")`,
		"elsewhere": `return elsewhere.Choose(w)`,
		"computed":  `return ferricstore.TransitionTo(elsewhere.Next(w.Payload()), nil), nil`,
		"by hand":   "client.Complete(ctx, ferricstore.CompleteOptions{ID: w.ID()})\nreturn nil, context.Canceled",
		"external":  `return ferricstore.TransitionTo("waiting", nil), nil // flow: external`,
	} {
		t.Run(name, func(t *testing.T) {
			result := checkCode(t, "import \"example.com/elsewhere\"\nvar _ = elsewhere.Key\n"+
				single("if w.Payload() != nil {\n"+out+"\n}\n"+again))
			for _, each := range result.found() {
				if strings.HasPrefix(each, "FLOW003") {
					t.Errorf("found %s", each)
				}
			}
		})
	}
}

func TestAWrapperOfYourOwnMayBeTheWayOut(t *testing.T) {
	code := single(again)
	code = strings.Replace(code, `agent.State("think", func(`, `agent.State("think", atMost(3, func(`, 1)
	code = strings.Replace(code, "\n\t})\n", "\n\t}))\n", 1)
	own := `
func atMost(times int, next ferricstore.WorkflowHandler) ferricstore.WorkflowHandler {
	return func(ctx context.Context, w W) (Outcome, error) {
		if w.Payload() == times { WAY }
		return next(ctx, w)
	}
}`
	checkCode(t, code+strings.ReplaceAll(own, "WAY", done)).finds().notChecked(0)
	checkAgain(t, code+strings.ReplaceAll(own, "WAY", "println(times)")).finds("FLOW003 error think")
	other := strings.ReplaceAll(code, "atMost(3, func", "elsewhere.Limit(func")
	other = strings.ReplaceAll(other, "elsewhere.Limit(func(ctx context.Context, w W) (Outcome, error) {\n"+again+"\n\t})", "elsewhere.Handler(W{})")
	checkAgain(t, "import \"example.com/elsewhere\"\n"+other).finds().notChecked(1)
}

func TestASignalIsAWayOutOfALoop(t *testing.T) {
	checkCode(t, single(again, state("stop", done), `client.Signal(context.Background(), ferricstore.SignalOptions{
		ID: "agent-1", IfStates: []string{"think"}, TransitionTo: "stop"})`)).finds()
}

// FLOW004: a state that is never reached

func TestAStateThatNothingLeadsTo(t *testing.T) {
	// "ship" is not reached because "pack" is not: that is told once.
	checkCode(t, single(done, state("pack", `return ferricstore.TransitionTo("ship", nil), nil`), state("ship", done))).
		finds("FLOW004 warning pack")
}

func TestTheStepsOfAnotherWorkflowSayNothingAboutThisOne(t *testing.T) {
	checkCode(t, single(done, state("invoice", done), `
	flows.Workflow("trip", "flight").
		State("flight", func(ctx context.Context, w W) (Outcome, error) { return w.Advance(ctx, "hotel") }).
		State("hotel", func(ctx context.Context, w W) (Outcome, error) { return ferricstore.CompleteWith(nil), nil })`)).
		finds("FLOW004 warning invoice")
}

func TestTheOtherWaysIntoAState(t *testing.T) {
	t.Parallel()
	for name, more := range map[string]string{
		"policy": `client.SetPolicy(ctx, "agent", ferricstore.PolicyOptions{Retry: &ferricstore.RetryPolicy{ExhaustedTo: "help"}})`,
		"signal": `client.Signal(ctx, ferricstore.SignalOptions{IfStates: []string{"think"}, TransitionTo: "help"})`,
		"unread": `client.Signal(ctx, ferricstore.SignalOptions{IfStates: []string{"think"}, TransitionTo: os.Args[1]})`,
		"any":    `client.Signal(ctx, ferricstore.SignalOptions{TransitionTo: "help"})`,
		"claim":  `client.StartAndClaim(ctx, ferricstore.StartAndClaimOptions{Type: "agent", InitialState: "help"})`,
		"create": `client.Create(ctx, ferricstore.CreateOptions{Type: "agent", State: "help"})`,
		"move":   `client.Transition(ctx, ferricstore.TransitionOptions{FromState: "think", ToState: "help"})`,
		"child":  `_ = ferricstore.ChildSpec{Type: "agent", State: "help"}`,
		"clock":  `client.ScheduleCreate(ctx, "s", ferricstore.ScheduleOptions{Target: map[string]any{"type": "agent", "state": "help"}})`,
		"later":  "var options ferricstore.CreateOptions\noptions.Type = \"agent\"\noptions.State = \"help\"\nclient.Create(ctx, options)",
	} {
		t.Run(name, func(t *testing.T) {
			checkCode(t, "import \"os\"\nvar _ = os.Args\n"+single(done, state("help", done), "ctx := context.Background()\n_ = ctx", more)).finds()
		})
	}
}

func TestAScheduleStartsFlows(t *testing.T) {
	for target, codes := range map[string][]string{
		// Without a state it starts in "queued", whatever the workflow says.
		`map[string]any{"type": "agent"}`:                   nil,
		`map[string]any{"type": "agent", os.Args[0]: "x"}`:  nil,
		`map[string]any{"type": "other"}`:                   {"FLOW004 warning queued"},
		`map[string]any{"type": "agent", "state": "think"}`: {"FLOW004 warning queued"},
	} {
		t.Run(target, func(t *testing.T) {
			checkCode(t, "import \"os\"\nvar _ = os.Args\n"+single(done, state("queued", done),
				"ctx := context.Background()\n_ = ctx",
				`client.ScheduleCreate(ctx, "s", ferricstore.ScheduleOptions{Target: `+target+`})`)).finds(codes...)
		})
	}
}

func TestAScheduleThatIsFilledLaterMayStartAnywhere(t *testing.T) {
	checkCode(t, single(done, state("help", done), "ctx := context.Background()\n_ = ctx", `
		target := map[string]any{"type": "agent"}
		target["state"] = "help"
		client.ScheduleCreate(ctx, "s", ferricstore.ScheduleOptions{Target: target})`)).finds()
}

func TestUsedUpRetriesLeadToAState(t *testing.T) {
	code := `
var patient = &ferricstore.RetryPolicy{MaxRetries: 9, ExhaustedTo: "ask_somebody"}

func main() {
	agent := flows.Workflow("agent", "think")
	agent.InstallPolicy(context.Background(), ferricstore.PolicyOptions{Retry: patient})
	` + state("think", `return ferricstore.TransitionTo("ship", nil), nil`) + `
	agent.State("ship", func(ctx context.Context, w W) (Outcome, error) { return ferricstore.CompleteWith(nil), nil },
		ferricstore.FlowStatePolicy{Retry: &ferricstore.RetryPolicy{ExhaustedTo: "lost"}})
	` + state("lost", done) + `
}`
	// "ask_somebody" has no handler, as the guide about retries advises.
	checkCode(t, code).finds().goes(map[string]string{
		"think": "ship | ask_somebody", "ship": "lost | completed", "lost": "ask_somebody | completed",
	})
	byState := strings.ReplaceAll(code, "{Retry: patient}", `{States: map[string]ferricstore.RetryPolicy{"think": *patient}}`)
	checkAgain(t, byState).finds().goes(map[string]string{"think": "ship | ask_somebody", "lost": "completed"})
}

func TestAHelperMayChooseTheNextState(t *testing.T) {
	checkCode(t, single(`choice := bySize(w)
		return choice, nil`, state("large", done), state("small", done), state("medium", done))+`
func bySize(w W) Outcome {
	if w.Payload() != nil {
		return ferricstore.TransitionTo("large", nil)
	}
	return ferricstore.TransitionTo("small", nil)
}`).finds("FLOW004 warning medium").goes(map[string]string{"think": "large | small"})
}

func TestAnOutcomeMayTakeAWayAround(t *testing.T) {
	t.Parallel()
	code := `
var table = map[string]Outcome{"yes": ferricstore.TransitionTo("ship", nil), "no": ferricstore.CompleteWith(nil)}

func audit(w W, outcome Outcome, err error) (Outcome, error) { println(w.ID()); return outcome, err }

func named(w W) (outcome Outcome, err error) {
	defer func() { println(w.ID()) }()
	outcome = ferricstore.TransitionTo("ship", nil)
	if w.Payload() == nil {
		outcome = ferricstore.CompleteWith(nil)
	}
	return
}

func pair() (Outcome, bool) { return ferricstore.TransitionTo("ship", nil), true }

type decision struct{ outcome Outcome }
` + single("BODY", state("ship", done))
	for body, want := range map[string]string{
		`return table[w.Type()], nil`:                                                               "ship | completed",
		`return audit(w, ferricstore.TransitionTo("ship", nil), nil)`:                               "ship",
		`return named(w)`:                                                                           "ship | completed",
		`outcome, _ := pair(); return outcome, nil`:                                                 "ship",
		`made := []Outcome{ferricstore.TransitionTo("ship", nil)}; return made[0], nil`:             "ship",
		`d := decision{ferricstore.TransitionTo("ship", nil)}; return d.outcome, nil`:               "ship",
		`d := decision{}; d.outcome = ferricstore.TransitionTo("ship", nil); return d.outcome, nil`: "ship",
		`if outcome, ok := pair(); ok { return outcome, nil }; ` + done:                             "ship | completed",
		`choose := func() (Outcome, error) { return pair2(w) }; return choose()`:                    "ship",
	} {
		t.Run(body, func(t *testing.T) {
			checkCode(t, strings.Replace(code, "BODY", body, 1)+`
func pair2(w W) (Outcome, error) { return ferricstore.TransitionTo("ship", nil), nil }`).
				finds().goes(map[string]string{"think": want}).notChecked(0)
		})
	}
}

func TestAHelperThatCannotBeReadSilencesTheRule(t *testing.T) {
	result := checkCode(t, "import \"example.com/elsewhere\"\n"+single("return elsewhere.Choose(w)", state("large", done))).
		finds().notChecked(1)
	contains(t, result.report.unread[0].What, "what this returns")
	contains(t, result.report.asText(), "think -> ?  (not all of it can be read)")
}

func TestAHandlerForAStateOfTheServerNeverRuns(t *testing.T) {
	t.Parallel()
	for name := range reserved {
		t.Run(name, func(t *testing.T) {
			one := checkCode(t, single(done, state(name, done))).only("FLOW004 warning " + name)
			contains(t, one.Message, "never runs")
		})
	}
}

// FLOW005: a target that cannot be read

func TestATargetThatIsComputed(t *testing.T) {
	result := checkCode(t, single(`return ferricstore.TransitionTo(w.Payload().(string), nil), nil`, state("ship", done))).
		finds("FLOW005 warning think").notChecked(1)
	contains(t, result.report.unread[0].What, "the name of the next state")
}

func TestATargetFromAFewNamesCanBeRead(t *testing.T) {
	t.Parallel()
	code := `
var next = map[string]string{"paid": "ship", "new": "ship"}
var order = []string{"ship", "ship"}
func choose(w W) string {
	if w.Payload() != nil { return "ship" }
	return next["new"]
}
` + single(`return ferricstore.TransitionTo(TARGET, nil), nil`, state("ship", done))
	for _, target := range []string{`next[w.Type()]`, `next["paid"]`, `choose(w)`, `order[1]`} {
		t.Run(target, func(t *testing.T) {
			checkCode(t, strings.ReplaceAll(code, "TARGET", target)).finds().goes(map[string]string{"think": "ship"})
			// The table may be changed while the program runs, so what it leads to is
			// not sure.
			other := checkAgain(t, strings.ReplaceAll(strings.ReplaceAll(code, "TARGET", target), `"new": "ship"`, `"new": "bill"`))
			if other.report.count(isWrong) != 0 {
				t.Errorf("found %v", other.found())
			}
		})
	}
}

func TestATableThatCannotBeRead(t *testing.T) {
	checkCode(t, "var next = map[string]string{}\nfunc init() { next[\"paid\"] = \"ship\" }\n"+
		single(`return ferricstore.TransitionTo(next[w.Type()], nil), nil`)).finds("FLOW005 warning think")
}

func TestAVariableWithSeveralValues(t *testing.T) {
	result := checkCode(t, single(`target := "ship"
		if w.Payload() == nil { target = "lost" }
		return ferricstore.TransitionTo(target, nil), nil`, state("ship", done)))
	result.finds("FLOW001 warning think").goes(map[string]string{"think": "ship | lost"})
}

// FLOW006: an outcome that is not returned

func TestAForgottenReturn(t *testing.T) {
	// Again one message: that "ship" is never reached follows from it.
	result := checkCode(t, single("ferricstore.TransitionTo(\"ship\", nil)\n"+done, state("ship", done)))
	one := result.only("FLOW006 error think")
	result.isAt(one, `TransitionTo("ship"`)
	contains(t, one.Fix, `return ferricstore.TransitionTo("ship", nil), nil`)
	checkAgain(t, single("_ = ferricstore.TransitionTo(\"ship\", nil)\n"+done, state("ship", done))).finds("FLOW006 error think")
}

func TestAHelperWhoseAnswerIsLeftOutMayBeMeant(t *testing.T) {
	code := single("tell(w)\nreturn ferricstore.TransitionTo(\"ship\", nil), nil", state("ship", done)) + `
func tell(w W) (Outcome, error) { println(w.ID()); return ferricstore.TransitionTo("ship", nil), nil }`
	one := checkCode(t, code).only("FLOW006 warning think")
	contains(t, one.Fix, "return tell(w), if that is the answer")
	checkAgain(t, strings.ReplaceAll(code, "tell(w)\n", "_, _ = tell(w)\n")).finds("FLOW006 warning think")
	checkAgain(t, strings.ReplaceAll(code, "tell(w)\n", "_, err := tell(w)\nif err != nil { return nil, err }\n")).
		finds("FLOW006 warning think")
}

func TestAHelperThatReturnsNothingOfInterestMayBeCalled(t *testing.T) {
	checkCode(t, single(`note(w)
		client.Transition(ctx, ferricstore.TransitionOptions{ID: "another", ToState: "ship"})
		outcome := ferricstore.CompleteWith(nil)
		return outcome, nil`)+"\nfunc note(w W) bool { println(w.ID()); return true }").finds()
}

// FLOW007: nothing is returned

func TestNilWithoutAnErrorIsAnError(t *testing.T) {
	result := checkCode(t, single("if w.Payload() == nil {\nreturn nil, nil\n}\n"+done))
	one := result.only("FLOW007 error think")
	result.goes(map[string]string{"think": "completed | failed"}) // The worker fails it.
	result.isAt(one, "return nil, nil")
	contains(t, one.Fix, "return ferricstore.CompleteWith(nil), nil")
}

func TestAnOutcomeThatMayBeNil(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{
		"declared": "var next Outcome\nif w.Payload() != nil { next = ferricstore.CompleteWith(nil) }\nreturn next, nil",
		"named":    "return func() (next Outcome, err error) {\nif w.Payload() != nil { next = ferricstore.CompleteWith(nil) }\nreturn }()",
	} {
		t.Run(name, func(t *testing.T) { checkCode(t, single(body)).finds("FLOW007 warning think") })
	}
}

func TestNilWithAnErrorIsRight(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{
		"error":    "if err := ctx.Err(); err != nil { return nil, err }\n" + done,
		"declared": "var next Outcome\nif err := ctx.Err(); err != nil { return next, err }\n" + done,
		"helper":   "if ctx.Err() != nil { return stop(ctx) }\n" + done,
		"set":      "var next Outcome\nif w.Payload() != nil { next = ferricstore.CompleteWith(nil) } else { next = ferricstore.FailWith(\"no\") }\nreturn next, nil",
		"looked":   "if next := maybe(w); next != nil { return next, nil }\n" + done,
	} {
		t.Run(name, func(t *testing.T) {
			checkCode(t, single(body)+`
func stop(ctx context.Context) (Outcome, error) { return nil, ctx.Err() }
func maybe(w W) Outcome { if w.Payload() != nil { return nil }; return ferricstore.CompleteWith(nil) }`).finds()
		})
	}
}

// Steps

func TestStepsAreFollowed(t *testing.T) {
	checkCode(t, single(`
		step, err := w.Step(ctx, "flight", func() (any, error) { return 1, nil }, "hotel")
		if err != nil { return nil, err }
		return step.OutcomeOr(ferricstore.TransitionTo("confirm", nil)), nil`,
		state("hotel", `
		step, err := w.Step(ctx, "hotel", func() (any, error) { return 1, nil }, "confirm")
		if err != nil { return nil, err }
		if outcome, applied := step.AppliedOutcome(); applied { return outcome, nil }
		`+done), state("confirm", done))).
		finds().goes(map[string]string{"think": "hotel", "hotel": "confirm", "confirm": "completed"})
}

func TestAStepToAStateWithoutAHandler(t *testing.T) {
	one := checkCode(t, single(`
		if _, err := w.Advance(ctx, "booked"); err != nil { return nil, err }
		`+done)).only("FLOW001 error think")
	contains(t, one.Why, "dies")
	// Nothing waits there, so the way for a state that waits would only hide it.
	lacks(t, one.Fix, "flow: external")
	contains(t, one.Fix, "what comes after this line")
}

func TestStepsInLoops(t *testing.T) {
	checkCode(t, single(`
	places:
		for _, place := range []string{"a", "b"} {
			if _, err := w.Advance(ctx, "b"); err != nil { return ferricstore.TransitionTo("d", nil), nil }
			switch place {
			case "home":
				break places
			case "here":
				continue
			case "far":
				fallthrough
			default:
				if _, err := w.Advance(ctx, "c"); err != nil { return nil, err }
			}
		}
		for {
			if w.Payload() != nil { `+done+` }
		}`, state("b", done), state("c", done), state("d", done))).
		finds().goes(map[string]string{
		"think": "b | d | completed", "b": "c | b | d | completed", "c": "b | d | completed",
	})
}

func TestASwitchWithADefaultLeavesNothingOver(t *testing.T) {
	code := single(`
		switch w.Payload() {
		case "paid":
			return ferricstore.TransitionTo("ship", nil), nil
		CASE
			return ferricstore.FailWith("declined"), nil
		}
		`+done, state("ship", done))
	checkCode(t, strings.ReplaceAll(code, "CASE", "default:")).finds().goes(map[string]string{"think": "ship | failed"})
	checkAgain(t, strings.ReplaceAll(code, "CASE", `case "late":`)).finds().
		goes(map[string]string{"think": "ship | completed | failed"})
	typed := strings.ReplaceAll(strings.ReplaceAll(code, "switch w.Payload()", "switch w.Payload().(type)"), `case "paid"`, "case string")
	checkAgain(t, strings.ReplaceAll(typed, "CASE", "default:")).finds().goes(map[string]string{"think": "ship | failed"})
}

func TestASelectWaitsForOneOfItsCases(t *testing.T) {
	checkCode(t, single(`
		answer := make(chan int)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-answer:
			return ferricstore.TransitionTo("ship", nil), nil
		}`, state("ship", done))).finds().goes(map[string]string{"think": "ship"})
}

func TestFunctionsInAHandlerUseItsFlow(t *testing.T) {
	checkCode(t, single(`
		book := func(name string) error { _, err := w.Advance(ctx, "ship"); return err }
		if err := book("card"); err != nil { return nil, err }
		var again func(int) int
		again = func(n int) int { if n == 0 { return 0 }; return again(n - 1) }
		again(3)
		return ship(ctx, w)`, `agent.State("ship", ship)`)+`
func ship(ctx context.Context, w W) (Outcome, error) { return ferricstore.CompleteWith(nil), nil }`).
		finds().goes(map[string]string{"think": "ship", "ship": "completed"})
}

func TestMethodsAndInterfacesAreFollowed(t *testing.T) {
	checkCode(t, `
type planner interface{ plan(ctx context.Context, w W) (Outcome, error) }
type fast struct{ to string }
func (f *fast) plan(ctx context.Context, w W) (Outcome, error) { return ferricstore.TransitionTo("act", nil), nil }
type agent struct{ planner planner }
func (a agent) think(ctx context.Context, w W) (Outcome, error) { return a.planner.plan(ctx, w) }
func (a agent) act(ctx context.Context, w W) (Outcome, error) { return ferricstore.CompleteWith(nil), nil }
func main() {
	a := agent{&fast{}}
	flows.Workflow("agent", "think").State("think", a.think).State("act", a.act)
}`).finds().goes(map[string]string{"think": "act", "act": "completed"}).notChecked(0)
}

func TestAnObjectThatHandsItsWorkToAnotherIsNoLoop(t *testing.T) {
	// The type of the other one is not in the project, so the only one there is it
	// itself.
	const shops = `
type shop interface {
	pay(ctx context.Context, w W) (Outcome, error)
	total(w W) int
}
type logged struct{ shop }
func (l *logged) pay(ctx context.Context, w W) (Outcome, error) { return l.shop.pay(ctx, w) }
func (l *logged) total(w W) int { return l.shop.total(w) }
var bank shop
`
	checkCode(t, single("return bank.pay(ctx, w)", state("ship", done))+shops).finds().notChecked(1)
	checkAgain(t, single("_ = bank.total(w)\nreturn ferricstore.TransitionTo(\"ship\", nil), nil", state("ship", done))+shops).
		finds().goes(map[string]string{"think": "ship", "ship": "completed"}).notChecked(0)
}

func TestFunctionsThatCallEachOtherLeaveNothingUnread(t *testing.T) {
	const functions = `
func first(w W) (Outcome, error) {
	if w.Payload() == nil { return ferricstore.TransitionTo("ship", nil), nil }
	return second(w)
}
func second(w W) (Outcome, error) { return first(w) }
func longer(w W, text string) (Outcome, error) {
	if w.Payload() == nil { return ferricstore.TransitionTo("ship", nil), nil }
	return longer(w, text + "x")
}`
	for _, body := range []string{
		"return first(w)", "return second(w)", "second(w)\nreturn first(w)", `return longer(w, "a")`,
	} {
		t.Run(body, func(t *testing.T) {
			checkCode(t, single(body, state("ship", done))+functions).
				goes(map[string]string{"think": "ship", "ship": "completed"}).notChecked(0)
		})
	}
}

func TestFunctionsThatAreToldWhereToGo(t *testing.T) {
	checkCode(t, single(`return move(w, "act", "stop")`, state("act", `return move(w, "think", "stopp")`), state("stop", done))+`
func move(w W, to string, otherwise string) (Outcome, error) {
	if w.Payload() == nil { return leave(otherwise), nil }
	return leave(to), nil
}
func leave(state string) Outcome { return ferricstore.TransitionTo(state, nil) }`).
		// What one call gives counts for that call only.
		finds("FLOW001 error act").goes(map[string]string{"think": "stop | act", "act": "stopp | think"})
}

func TestFunctionsThatGiveEachOtherAStateAreFollowed(t *testing.T) {
	checkCode(t, single(`return first(w, "ship")`, state("ship", done))+`
func first(w W, state string) (Outcome, error) {
	if w.Payload() == nil { return second(w, "help") }
	return second(w, state)
}
func second(w W, state string) (Outcome, error) {
	if w.Payload() == 1 { return first(w, state) }
	return ferricstore.TransitionTo(state, nil), nil
}`).finds("FLOW001 error think").goes(map[string]string{"think": "help | ship"})
}

func TestTheContextInTheHandsOfOthers(t *testing.T) {
	// Code that cannot be read may move the Flow, so nobody can say what follows.
	checkCode(t, "import \"example.com/elsewhere\"\n"+single("elsewhere.Choose(w)\n"+again, state("ship", done))).finds()
}
