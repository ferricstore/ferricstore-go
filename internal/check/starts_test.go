package check

import (
	"strings"
	"testing"
)

// FLOW002 in the code that starts Flows, when the handlers are somewhere else.

const worker = `
func main() {
	orders := flows.Workflow("order", "charge")
	orders.State("charge", func(ctx context.Context, w W) (Outcome, error) {
		return ferricstore.TransitionTo("ship", nil), nil
	})
	orders.State("ship", func(ctx context.Context, w W) (Outcome, error) {
		return ferricstore.CompleteWith(nil), nil
	})
}`

func startedBy(t *testing.T, code string) *checked {
	t.Helper()
	return checkFilesAgain(t, map[string]string{
		"worker/main.go": source(worker),
		"shop/main.go":   source("func main() {\n\tctx := context.Background()\n\t_ = ctx\n" + code + "\n}"),
	})
}

func TestAProgramThatStartsFlowsInAStateWithoutAHandler(t *testing.T) {
	t.Parallel()
	const start = `orders.Start(ctx, "order-1", nil, ferricstore.CreateOptions{})`
	for name, each := range map[string]struct{ code, state, line, message, fix string }{
		"a workflow": {
			`orders := flows.Workflow("order", "chrage")` + "\n" + start,
			"chrage", "Workflow(", `Flows start in "chrage", which has no handler`, `write "charge"`,
		},
		"without a first state": {
			`orders := flows.Workflow("order", "")` + "\n" + start,
			"queued", "Workflow(", `no first state is given, so Flows start in "queued", with no handler`, `such as "charge"`,
		},
		"a client": {
			`client.Create(ctx, ferricstore.CreateOptions{ID: "order-1", Type: "order", State: "chrage"})`,
			"chrage", "Create(", `this starts a Flow of type "order" in "chrage", which has no handler`, `write "charge"`,
		},
		"a client without a state": {
			`client.Create(ctx, ferricstore.CreateOptions{ID: "order-1", Type: "order"})`,
			"queued", "Create(", `this starts a Flow of type "order" in "queued", which has no handler`, `State: "charge"`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			result := startedBy(t, each.code)
			one := result.only("FLOW002 error " + each.state)
			if one.File != "shop/main.go" {
				t.Errorf("told about %s", one.File)
			}
			result.isAt(one, each.line)
			contains(t, one.Message, each.message)
			contains(t, one.Fix, each.fix)
		})
	}
}

func TestAProgramThatStartsFlowsWhereTheyAreHandled(t *testing.T) {
	t.Parallel()
	for name, code := range map[string]string{
		"a workflow":       `flows.Workflow("order", "charge").Start(ctx, "order-1", nil, ferricstore.CreateOptions{})`,
		"a client":         `client.Create(ctx, ferricstore.CreateOptions{ID: "order-1", Type: "order", State: "ship"})`,
		"another type":     `client.Create(ctx, ferricstore.CreateOptions{ID: "note-1", Type: "note", State: "wriet"})`,
		"no Flow":          `_ = flows.Workflow("order", "")`,
		"said":             `flows.Workflow("order", "bank").Start(ctx, "order-1", nil, ferricstore.CreateOptions{}) // flow: external`,
		"said at a client": `client.Create(ctx, ferricstore.CreateOptions{ID: "order-1", Type: "order", State: "bank"}) // flow: external`,
		"kept quiet":       `client.Create(ctx, ferricstore.CreateOptions{ID: "order-1", Type: "order"}) // flow: ignore FLOW002`,
	} {
		t.Run(name, func(t *testing.T) { startedBy(t, code).finds() })
	}
}

func TestAStateThatIsPerhapsStartedInIsAWarning(t *testing.T) {
	startedByParallel := func(code string) *checked { t.Helper(); return startedBy(t, code) }
	t.Parallel()
	startedByParallel(`state := "charge"
	if len(ctx.Err().Error()) > 0 { state = "chrage" }
	client.Create(ctx, ferricstore.CreateOptions{ID: "order-1", Type: "order", State: state})`).finds("FLOW002 warning chrage")
	startedByParallel(`client.Create(ctx, ferricstore.CreateOptions{ID: "order-1", Type: "order", State: ctx.Err().Error()})`).finds()
}

func TestAWorkerThatStartsNothingNeedsNoFirstState(t *testing.T) {
	t.Parallel()
	files := func(first string) map[string]string {
		return map[string]string{
			"worker/main.go": source(strings.Replace(worker, `"order", "charge"`, `"order", ""`, 1)),
			"shop/main.go": source(`
func main() {
	flows.Workflow("order", "` + first + `").Start(context.Background(), "order-1", nil, ferricstore.CreateOptions{})
}`),
		}
	}
	checkFilesAgain(t, files("charge")).finds()
	checkFilesAgain(t, files("chrage")).finds("FLOW002 error chrage")
	// Nothing comes to "charge" then.
	checkFilesAgain(t, files("ship")).finds("FLOW004 warning charge")
}

func TestEachWrongStartOfAnotherProgramIsTold(t *testing.T) {
	t.Parallel()
	startedBy(t, `flows.Workflow("order", "").Start(ctx, "order-1", nil, ferricstore.CreateOptions{})
	client.Create(ctx, ferricstore.CreateOptions{ID: "order-2", Type: "order"})
	client.Create(ctx, ferricstore.CreateOptions{ID: "order-3", Type: "order", State: "chrage"})`).
		finds("FLOW002 error queued", "FLOW002 error queued", "FLOW002 error chrage")
}

func TestOneWrongStartIsToldOnce(t *testing.T) {
	checkCode(t, `
func main() {
	orders := flows.Workflow("order", "")
	orders.State("charge", func(ctx context.Context, w W) (Outcome, error) { return ferricstore.CompleteWith(nil), nil })
	client.Create(context.Background(), ferricstore.CreateOptions{ID: "order-1", Type: "order"})
}
func more() {
	orders := flows.Workflow("order", "charge")
	orders.State("pack", func(ctx context.Context, w W) (Outcome, error) { return ferricstore.CompleteWith(nil), nil })
	client.Create(context.Background(), ferricstore.CreateOptions{ID: "order-2", Type: "order", State: "pakc"})
}`).finds("FLOW002 error queued", "FLOW002 error pakc")
}
