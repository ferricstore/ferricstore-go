package check

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// Comments that change what is told

func TestOneRuleCanBeIgnoredOnOneLine(t *testing.T) {
	result := checkCode(t, orders(typo+" // flow: ignore FLOW001")).finds()
	if result.report.suppressed != 1 {
		t.Errorf("%d suppressed", result.report.suppressed)
	}
	checkAgain(t, orders("return ferricstore.TransitionTo(\n\"shipp\", // flow: ignore FLOW001\nnil), nil")).finds()
}

func TestOnlyTheNamedRuleIsIgnored(t *testing.T) {
	checkCode(t, orders(typo+" // flow: ignore FLOW003")).finds("FLOW001 error charge")
	checkAgain(t, orders(typo+" // flow: ignore FLOW003, FLOW001 it is a test")).finds()
}

func TestACommentWithoutARuleDoesNothingAndSaysSo(t *testing.T) {
	for _, comment := range []string{"ignore", "ignore all", "exernal", "ignore FLOW999"} {
		result := checkAgain(t, orders(typo+" // flow: "+comment)).finds("FLOW000 warning", "FLOW001 error charge")
		contains(t, result.report.diagnostics[0].Message, `"// flow: `+comment+`" does nothing`)
	}
	checkAgain(t, orders(typo+" // flow: this is about water")).finds("FLOW001 error charge")
	checkAgain(t, orders(`println("// flow: ignore FLOW001"); `+typo)).finds("FLOW001 error charge")
}

func TestACommentAtAHandlerIsAboutTheHandler(t *testing.T) {
	code := single(again)
	line := `agent.State("think", func(ctx context.Context, w W) (Outcome, error) {`
	checkCode(t, strings.Replace(code, line, line+" // flow: ignore FLOW003 until it is cancelled", 1)).finds()
	// Inside of it, it is about that line.
	checkAgain(t, strings.Replace(code, again, again+" // flow: ignore FLOW003", 1)).finds("FLOW003 error think")
}

// The command

// module writes a module that uses the SDK of this repository.
func module(t *testing.T, files map[string]string) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	folder := t.TempDir()
	files["go.mod"] = "module example.com/app\n\ngo 1.24\n\nrequire " + sdkPath + " v0.0.0\n\nreplace " + sdkPath + " => " + root + "\n"
	for name, text := range files {
		path := filepath.Join(folder, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return folder
}

func run(arguments ...string) (code int, out, complaints string) {
	var written, complained bytes.Buffer
	code = Main(arguments, &written, &complained)
	return code, written.String(), complained.String()
}

func TestTheTextShowsTheWorkflowAndHowToCorrectIt(t *testing.T) {
	t.Chdir(module(t, map[string]string{"main.go": source(orders(
		`return ferricstore.TransitionTo("waiting", nil), nil`, strings.Replace(state("lost", typo), "agent.", "orders.", 1),
		`client.Signal(context.Background(), ferricstore.SignalOptions{IfStates: []string{"waiting"}, TransitionTo: "ship"})`))}))
	code, out, complaints := run(".")
	want := `order (main.go:15)
  charge -> waiting
  waiting -> ship  (no handler: a signal moves it on)
  ship -> completed
  lost -> shipp  (never reached)
  shipp  (no handler: nothing here moves it on)

main.go:22: warning FLOW004: no Flow comes to "lost"
  why: nothing leads there from "charge"
  fix: go to it from another state, or remove it when no Flow is in it any more

main.go:22: error FLOW001: "lost" goes to "shipp", which has no handler
  why: no worker takes a Flow in this state, so it stays there
  fix: write "ship" if that is what you mean, or add a handler for it. If the Flow waits there on purpose, for a signal or another program, add no handler, which would end the wait: mark the line with // flow: external

1 workflow, 1 error, 1 warning, 0 recommendations, 0 suppressed, 0 not checked
`
	if code != 1 || complaints != "" || sortedBlocks(out) != sortedBlocks(want) {
		t.Errorf("code %d, %s\n%s", code, complaints, out)
	}
}

// sortedBlocks makes the order of messages about one line unimportant.
func sortedBlocks(text string) string {
	blocks := strings.Split(text, "\n\n")
	slices.Sort(blocks)
	return strings.Join(blocks, "\n\n")
}

func TestJSONHasWhatAProgramNeeds(t *testing.T) {
	t.Chdir(module(t, map[string]string{"main.go": source(orders(typo))}))
	code, out, _ := run("--json", "./...")
	data := decoded(t, out)
	if code != 1 || data["errors"] != 1.0 || data["workflows"] != 1.0 || data["suppressed"] != 0.0 || data["not_checked"] != 0.0 {
		t.Errorf("code %d\n%s", code, out)
	}
	keys := func(of any) []string {
		var all []string
		for key := range of.(map[string]any) {
			all = append(all, key)
		}
		slices.Sort(all)
		return all
	}
	first := func(list any) any { return list.([]any)[0] }
	for name, want := range map[string][]string{
		"diagnostics": {"code", "file", "fix", "line", "message", "severity", "state", "why", "workflow"},
		"graph":       {"complete", "file", "initial_state", "line", "states", "workflow"},
	} {
		if got := keys(first(data[name])); !slices.Equal(got, want) {
			t.Errorf("%s has %v", name, got)
		}
	}
	states := first(data["graph"]).(map[string]any)["states"]
	if got := keys(first(states)); !slices.Equal(got, []string{"ends", "line", "next", "note", "reached", "reads", "state"}) {
		t.Errorf("a state has %v", got)
	}
	if unread, ok := data["unread"].([]any); !ok || len(unread) != 0 {
		t.Errorf("unread is %v", data["unread"])
	}
}

func TestExternalStatesAndOptions(t *testing.T) {
	t.Chdir(module(t, map[string]string{"main.go": source(waiting)}))
	if code, out, _ := run("--external", "waiting", "--external", "more"); code != 0 {
		t.Errorf("code %d\n%s", code, out)
	}
	if code, out, complaints := run("--help"); code != 0 || out != "" || !strings.Contains(complaints, "exit code:") {
		t.Errorf("code %d, %q %q", code, out, complaints)
	}
	if code, _, complaints := run("--nonsense"); code != 2 || !strings.Contains(complaints, "nonsense") {
		t.Errorf("code %d, %q", code, complaints)
	}
}

func TestCodeThatCannotBeRead(t *testing.T) {
	folder := module(t, map[string]string{
		"typed/main.go":   source("func main() { flows.Workflow(1, 2) }"),
		"syntax/main.go":  source("func main() {"),
		"empty/main.go":   "package main\n\nfunc main() {}\n",
		"tests/a.go":      "package tests\n",
		"tests/a_test.go": source(orders(typo)),
	})
	t.Chdir(folder)
	for pattern, want := range map[string]string{
		"./typed": "typed/main.go:", "./syntax": "syntax/main.go:", "./missing": "missing", "example.com/nothing": "nothing",
	} {
		if code, out, complaints := run(pattern); code != 2 || out != "" || !strings.Contains(complaints, want) {
			t.Errorf("%s: code %d, %q %q", pattern, code, out, complaints)
		}
	}
	if code, out, complaints := run("./empty"); code != 0 || !strings.Contains(out, "no workflow found") {
		t.Errorf("code %d, %q %q", code, out, complaints)
	}
}

// Our own code

func TestTheExamplesHaveNothingToTell(t *testing.T) {
	t.Chdir("../..")
	code, out, complaints := run("--json", "./examples/...")
	data := decoded(t, out)
	if code != 0 || data["workflows"].(float64) < 4 || len(data["diagnostics"].([]any)) != 0 {
		t.Errorf("code %d, %s\n%s", code, complaints, out)
	}
}

const guide = "../../docs/check.md"

func TestTheGuideShowsWhatTheCommandPrints(t *testing.T) {
	contents, err := os.ReadFile(guide)
	if err != nil {
		t.Fatal(err)
	}
	text := string(contents)
	program := regexp.MustCompile("(?s)```go\n(package main.*?)```").FindStringSubmatch(text)
	if program == nil {
		t.Fatal("no program in the guide")
	}
	t.Chdir(module(t, map[string]string{"orders.go": program[1]}))
	code, out, _ := run(".")
	if code != 1 || !strings.Contains(text, "```text\n"+out+"```") {
		t.Errorf("code %d, and the guide does not have\n%s", code, out)
	}
}

func TestTheGuideDescribesEveryRule(t *testing.T) {
	contents, err := os.ReadFile(guide)
	if err != nil {
		t.Fatal(err)
	}
	told := map[string]bool{}
	for _, row := range regexp.MustCompile(`(?m)^\| (FLOW\d+) \|`).FindAllStringSubmatch(string(contents), -1) {
		told[row[1]] = true
	}
	for code := range codes {
		if !told[code] {
			t.Errorf("the guide does not describe %s", code)
		}
	}
	if len(told) != len(codes) {
		t.Errorf("the guide describes %v", told)
	}
}

// recipe is the program of the guide that saves a key with its change.
func recipe(t *testing.T) string {
	t.Helper()
	contents, err := os.ReadFile(guide)
	if err != nil {
		t.Fatal(err)
	}
	found := regexp.MustCompile("(?s)```go\n(package shop.*?)```").FindStringSubmatch(string(contents))
	if found == nil {
		t.Fatal("no recipe in the guide")
	}
	return found[1]
}

func TestTheRecipeOfTheGuideHasNothingToTell(t *testing.T) {
	code := recipe(t)
	checkFiles(t, map[string]string{"app/main.go": code}).finds()
	// Its check is what makes it safe.
	without := strings.Replace(code, "if isNew == 1 {", "_ = isNew\n{", 1)
	checkFilesAgain(t, map[string]string{"app/main.go": without}).only("FLOW103 recommendation pack")
}
