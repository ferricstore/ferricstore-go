package check

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// tangled is a workflow whose helpers all call each other. Each of them ends
// with what end says, or gives the others what given says.
func tangled(given, end, first, kind string) string {
	var code strings.Builder
	code.WriteString("import \"net/http\"\nimport \"strings\"\nvar _ http.Client\nvar _ strings.Builder\n")
	for from := range 12 {
		fmt.Fprintf(&code, "func f%d(w W, to %s) (Outcome, error) {\nif w.ID() == \"\" {\n%s\n}\n", from, kind, end)
		for to := range 12 {
			fmt.Fprintf(&code, "if w.ID() == \"%d\" {\nreturn f%d(w, %s)\n}\n", to, to, given)
		}
		code.WriteString("return ferricstore.TransitionTo(\"ship\", nil), nil\n}\n")
	}
	return code.String() + `
func main() {
	orders := flows.Workflow("order", "charge")
	orders.State("charge", func(_ context.Context, w W) (Outcome, error) { return f0(w, ` + first + `) })
	orders.State("ship", func(context.Context, W) (Outcome, error) { return ferricstore.CompleteWith(nil), nil })
}`
}

func quickly(t *testing.T, code string) *checked {
	t.Helper()
	begin := time.Now()
	found := checkAgain(t, code)
	if took := time.Since(begin); took > 60*time.Second {
		t.Errorf("it took %s", took)
	}
	return found
}

func TestHelpersThatAllCallEachOtherAreReadQuickly(t *testing.T) {
	const done = `return ferricstore.TransitionTo("ship", nil), nil`
	const post = `call, _ := http.NewRequest("POST", "https://a.example", nil)
call.Header.Set("Idempotency-Key", to)
_, _ = http.DefaultClient.Do(call)
` + done
	for name, code := range map[string]string{
		"the same":       tangled("to", done, `"ship"`, "string"),
		"another one":    tangled(`"b"`, done, `"a"`, "string"),
		"a longer one":   tangled(`to + "x"`, done, `"a"`, "string"),
		"a state":        tangled("to", "return ferricstore.TransitionTo(to, nil), nil", `"ship"`, "string"),
		"a key":          tangled("to + to", post, `"a"`, "string"),
		"a longer slice": tangled(`append(to, "x")`, done, "nil", "[]string"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			quickly(t, code).finds().goes(map[string]string{"charge": "ship", "ship": "completed"})
		})
	}
}

func TestHelpersThatNeverEndAreReadQuickly(t *testing.T) {
	var code strings.Builder
	for from := range 24 {
		fmt.Fprintf(&code, "func f%d(w W) (Outcome, error) {\n", from)
		for to := range 23 {
			fmt.Fprintf(&code, "if w.ID() == \"%d\" {\nreturn f%d(w)\n}\n", to, (from+to+1)%24)
		}
		fmt.Fprintf(&code, "return f%d(w)\n}\n", (from+1)%24)
	}
	quickly(t, code.String()+`
func main() {
	flows.Workflow("order", "charge").State("charge", func(_ context.Context, w W) (Outcome, error) { return f0(w) })
}`).finds().notChecked(1)
}

func TestNamesThatHelpersMakeOfEachOtherAreReadQuickly(t *testing.T) {
	var code strings.Builder
	for from := range 12 {
		fmt.Fprintf(&code, "func f%d(w W) string {\n", from)
		for to := range 12 {
			fmt.Fprintf(&code, "if w.ID() == \"%d\" {\nreturn f%d(w)\n}\n", to, to)
		}
		code.WriteString("return \"ship\"\n}\n")
	}
	lines := "x0 := w.ID()\n"
	for step := 1; step <= 40; step++ {
		lines += fmt.Sprintf("x%d := x%d + x%d\nif w.ID() == \"%d\" {\nx%d = x%d\n}\n", step, step-1, step-1, step, step, step-1)
	}
	for name, body := range map[string]string{
		"functions": "return ferricstore.TransitionTo(f0(w), nil), nil",
		"variables": lines + "return ferricstore.TransitionTo(x40, nil), nil",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			quickly(t, code.String()+`
func main() {
	flows.Workflow("order", "charge").State("charge", func(_ context.Context, w W) (Outcome, error) {
		`+body+`
	})
}`).finds("FLOW005 warning charge")
		})
	}
}

func TestAHandlerThatGoesThroughVeryManyFunctionsIsNotGuessedAt(t *testing.T) {
	var code strings.Builder
	for step := range 60 {
		fmt.Fprintf(&code, "func f%d(w W) (Outcome, error) { return f%d(w) }\n", step, step+1)
	}
	checkCode(t, code.String()+`
func f60(w W) (Outcome, error) { return ferricstore.CompleteWith(nil), nil }

func main() {
	flows.Workflow("order", "charge").State("charge", func(_ context.Context, w W) (Outcome, error) { return f0(w) })
}`).finds().notChecked(1)
}

func TestARequestThatIsGivenToItself(t *testing.T) {
	checkCode(t, `import "net/http"

type builder struct{ call *http.Request }

func (b *builder) with(other *builder) *builder { return other }

func main() {
	flows.Workflow("order", "charge").State("charge", func(_ context.Context, w W) (Outcome, error) {
		call, _ := http.NewRequest("POST", "https://a.example", nil)
		one := &builder{call}
		one.with(one).with(one)
		one = one.with(one)
		_, err := http.DefaultClient.Do(one.call)
		return ferricstore.CompleteWith(nil), err
	})
}`).finds()
}

// texts returns twelve functions that all call each other with this text.
func texts(given string) string {
	var code strings.Builder
	for from := range 12 {
		fmt.Fprintf(&code, "func f%d(name string) string {\n", from)
		for to := range 12 {
			fmt.Fprintf(&code, "if name == \"%d\" {\nreturn f%d(%s)\n}\n", to, to, given)
		}
		code.WriteString("return name\n}\n")
	}
	return code.String()
}

func TestManyCallsWithManyHeadersAreReadQuickly(t *testing.T) {
	t.Parallel()
	quickly(t, `import "net/http"
`+texts("name")+`
func main() {
	flows.Workflow("order", "charge").State("charge", func(_ context.Context, w W) (Outcome, error) {
		call, _ := http.NewRequest("POST", "https://a.example", nil)
		`+strings.Repeat("call.Header.Set(f0(\"X-Name\"), w.ID())\n", 300)+`
		`+strings.Repeat("_, _ = http.DefaultClient.Do(call)\n", 500)+`
		return ferricstore.CompleteWith(nil), nil
	})
}`).finds()
}

func TestAHandlerThatCallsVeryManyFunctionsIsReadQuickly(t *testing.T) {
	t.Parallel()
	var calls strings.Builder
	for name := range 3000 {
		fmt.Fprintf(&calls, "_ = f0(\"%d-\")\n", name)
	}
	quickly(t, texts(`name + "x"`)+`
func main() {
	flows.Workflow("order", "charge").State("charge", func(_ context.Context, w W) (Outcome, error) {
		`+calls.String()+`
		return ferricstore.CompleteWith(nil), nil
	})
}`).finds()
}
