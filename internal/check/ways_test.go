package check

import (
	"strings"
	"testing"
)

// Outcomes that come from somewhere the checker cannot look into, and jumps.

func TestAnOutcomeFromAChannelIsNotGuessedAt(t *testing.T) {
	t.Parallel()
	const work = `
	result := make(chan Outcome, 1)
	go func() { result <- ferricstore.TransitionTo("ship", nil) }()
`
	for name, body := range map[string]string{
		"received":  work + `return <-result, nil`,
		"checked":   work + "next, isOpen := <-result\nif !isOpen { return nil, context.Canceled }\nreturn next, nil",
		"selected":  work + "select {\ncase next := <-result:\nreturn next, nil\ncase <-ctx.Done():\nreturn nil, ctx.Err()\n}",
		"ranged":    work + "for next := range result { return next, nil }\nreturn nil, context.Canceled",
		"asserted":  "var next any = maybe(w)\nreturn next.(Outcome), nil",
		"made sure": "if next, ok := maybe(w).(Outcome); ok { return next, nil }\nreturn nil, context.Canceled",
		"switched":  "switch next := maybe(w).(type) {\ncase Outcome:\nreturn next, nil\n}\nreturn nil, context.Canceled",
	} {
		t.Run(name, func(t *testing.T) {
			checkCode(t, single(body, state("ship", done))+`
func maybe(w W) any { return w.Payload() }`).finds().goes(map[string]string{"think": "?"}).notChecked(1)
		})
	}
}

func TestATypeAssertionKeepsWhatIsKnown(t *testing.T) {
	checkCode(t, single(`
	next := ferricstore.TransitionTo("ship", nil)
	return Outcome(next).(ferricstore.TransitionResult), nil`, state("ship", done))).
		finds().goes(map[string]string{"think": "ship"}).notChecked(0)
}

func TestAGotoIsFollowed(t *testing.T) {
	t.Parallel()
	for name, each := range map[string]struct{ body, ways string }{
		"on": {`
	if w.Payload() == nil { goto bad }
	return ferricstore.TransitionTo("ship", nil), nil
bad:
	return ferricstore.FailWith("no"), nil`, "ship | failed"},
		"only way": {`
	goto end
end:
	return ferricstore.TransitionTo("ship", nil), nil`, "ship"},
		"out of a loop": {`
	for {
		switch {
		case w.Payload() == nil:
			goto end
		}
	}
end:
	return ferricstore.TransitionTo("ship", nil), nil`, "ship"},
		"back": {`
	next := ferricstore.TransitionTo("ship", nil)
again:
	if w.Payload() == nil { return next, nil }
	next = ferricstore.TransitionTo("pack", nil)
	goto again`, "ship | pack"},
		"through labels": {`
	goto second
first:
	return ferricstore.TransitionTo("ship", nil), nil
second:
	goto first`, "ship"},
	} {
		t.Run(name, func(t *testing.T) {
			more := []string{state("ship", done)}
			if strings.Contains(each.body, `"pack"`) {
				more = append(more, state("pack", done))
			}
			checkCode(t, single(each.body, more...)).finds().goes(map[string]string{"think": each.ways}).notChecked(0)
		})
	}
}

func TestAGotoThatOnlyGoesRoundIsALoop(t *testing.T) {
	checkCode(t, single(`
again:
	if w.Payload() == nil { goto again }
	return ferricstore.TransitionTo("think", nil), nil`)).only("FLOW003 error think")
}

func TestAnOutcomeThatAFunctionInTheHandlerSets(t *testing.T) {
	t.Parallel()
	ship := state("ship", done)
	for name, each := range map[string]struct {
		body, ways string
		unread     int
	}{
		"given to another": {`
	var next Outcome
	err := elsewhere.Retry(func() error { next = ferricstore.TransitionTo("ship", nil); return nil })
	if err != nil { return nil, err }
	return next, nil`, "ship", 0},
		"given to your own": {`
	var next Outcome
	err := locked(func() error { next = ferricstore.TransitionTo("ship", nil); return nil })
	return next, err`, "ship", 0},
		"by its address": {`
	var next Outcome
	decide(&next)
	return next, nil`, "?", 1},
		"deferred": {`
	return func() (next Outcome, err error) {
		defer func() { if err != nil { next, err = ferricstore.TransitionTo("ship", nil), nil } }()
		if err := ctx.Err(); err != nil { return nil, err }
		return ferricstore.CompleteWith(nil), nil
	}()`, "ship | completed", 0},
	} {
		t.Run(name, func(t *testing.T) {
			checkCode(t, "import \"example.com/elsewhere\"\nvar _ = elsewhere.Key\n"+single(each.body, ship)+`
func locked(work func() error) error { return work() }
func decide(next *Outcome) { *next = ferricstore.TransitionTo("ship", nil) }`).
				finds().goes(map[string]string{"think": each.ways}).notChecked(each.unread)
		})
	}
}
