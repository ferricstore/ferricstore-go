package check

import (
	"cmp"
	"go/ast"
	"go/token"
	"regexp"
	"slices"
	"strings"
)

// How bad a problem is. Only an error changes the exit code.
const (
	isWrong       = "error"
	isDoubtful    = "warning"
	isRecommended = "recommendation"
)

var (
	ignores       = regexp.MustCompile(`^ignore\s+(FLOW\d{3}(?:\s*,\s*FLOW\d{3})*)\b`)
	marksExternal = regexp.MustCompile(`^external\b`)
	firstWord     = regexp.MustCompile(`^\w*`)
	betweenCodes  = regexp.MustCompile(`\s*,\s*`)
)

var codes = map[string]bool{
	"FLOW000": true, "FLOW001": true, "FLOW002": true, "FLOW003": true, "FLOW004": true, "FLOW005": true,
	"FLOW006": true, "FLOW007": true, "FLOW101": true, "FLOW102": true, "FLOW103": true,
}

// diagnostic is one thing that is wrong or doubtful, with the reason and the way
// to correct it.
type diagnostic struct {
	Code     string  `json:"code"`
	Severity string  `json:"severity"`
	File     string  `json:"file"`
	Line     int     `json:"line"`
	Workflow string  `json:"workflow"`
	State    *string `json:"state"`
	Message  string  `json:"message"`
	Why      string  `json:"why"`
	Fix      string  `json:"fix"`
}

// text is what a diagnostic says.
type text struct{ message, why, fix string }

// notRead is a place that nothing can be said about before the program runs.
type notRead struct {
	File string `json:"file"`
	Line int    `json:"line"`
	What string `json:"what"`
}

// report is the result of a run.
type report struct {
	files       int
	views       []workflowView
	diagnostics []diagnostic
	suppressed  int
	unread      []notRead
}

func (r *report) count(severity string) int {
	number := 0
	for _, each := range r.diagnostics {
		if each.Severity == severity {
			number++
		}
	}
	return number
}

// check applies every rule to every workflow.
func check(all *flows, external []string) *report {
	guards := newGuards(all.program)
	repeats := &repeats{newKeys(all.program), guards}
	readings := map[*workflow]*reading{}
	for _, flow := range all.workflows {
		readings[flow] = readHandlers(all.program, flow, guards)
	}
	results := &results{program: all.program, found: map[resultKey]bool{}, ignored: map[resultKey]bool{}}
	made := &report{files: len(all.program.files)}
	seen := map[ast.Node]bool{}
	for _, flow := range all.workflows {
		rules := newRules(all, flow, readings, external, results)
		rules.apply()
		rules.recommend(repeats)
		made.views = append(made.views, rules.view())
		for _, each := range unreadIn(flow, readings[flow]) {
			if !seen[each.place.node] {
				seen[each.place.node] = true
				made.unread = append(made.unread, notRead{each.place.file.label, all.program.line(each.place.at), each.what})
			}
		}
	}
	results.checkComments()
	slices.SortStableFunc(made.views, func(a, b workflowView) int {
		return cmp.Or(strings.Compare(a.File, b.File), cmp.Compare(a.Line, b.Line))
	})
	slices.SortStableFunc(made.unread, func(a, b notRead) int {
		return cmp.Or(strings.Compare(a.File, b.File), cmp.Compare(a.Line, b.Line))
	})
	slices.SortStableFunc(results.all, func(a, b diagnostic) int {
		return cmp.Or(strings.Compare(a.File, b.File), cmp.Compare(a.Line, b.Line), strings.Compare(a.Code, b.Code))
	})
	made.diagnostics, made.suppressed = results.all, len(results.ignored)
	return made
}

// unreadIn lists the places in a workflow that cannot be read.
func unreadIn(flow *workflow, reading *reading) []unreadPlace {
	found := slices.Clone(flow.unread)
	for _, each := range reading.computed {
		found = append(found, unreadPlace{each.place, "the name of the next state"})
	}
	for _, each := range reading.unread {
		what := "what this returns"
		if handler := flow.handlers[each.state]; handler != nil && handler.run == nil {
			what = "the handler"
		}
		found = append(found, unreadPlace{each.place, what})
	}
	return found
}

type resultKey struct {
	code, file     string
	line           int
	state, message string
}

// results collects what the rules find, except for what a comment tells to
// ignore.
type results struct {
	*program
	all     []diagnostic
	found   map[resultKey]bool
	ignored map[resultKey]bool
}

func (r *results) add(code, severity string, where place, flow string, state *string, said text) {
	one := diagnostic{
		code, severity, where.file.label, r.line(where.at), flow, state, said.message, said.why, said.fix,
	}
	key := resultKey{code: code, file: one.File, line: one.Line, message: one.Message}
	if state != nil {
		key.state = *state
	}
	for _, comment := range r.commentsAt(where) {
		if slices.Contains(ignoredCodes(comment), code) {
			r.ignored[key] = true
			return
		}
	}
	if !r.found[key] {
		r.found[key] = true
		r.all = append(r.all, one)
	}
}

// commentsAt returns the comments for the checker on the lines of a place.
func (p *program) commentsAt(where place) []string {
	if len(where.file.comments) == 0 {
		return nil
	}
	var found []string
	for line := p.line(where.at); line <= p.line(where.last); line++ {
		if comment, ok := where.file.comments[line]; ok {
			found = append(found, comment)
		}
	}
	return found
}

func (p *program) isMarkedExternal(where place) bool {
	return slices.ContainsFunc(p.commentsAt(where), marksExternal.MatchString)
}

func ignoredCodes(comment string) []string {
	if match := ignores.FindStringSubmatch(comment); match != nil {
		return betweenCodes.Split(match[1], -1)
	}
	return nil
}

// checkComments tells about a comment that was meant for this checker and says
// nothing to it.
func (r *results) checkComments() {
	for _, file := range r.files {
		for line, comment := range file.comments {
			named := ignoredCodes(comment)
			isKnown := !slices.ContainsFunc(named, func(code string) bool { return !codes[code] })
			if marksExternal.MatchString(comment) || len(named) > 0 && isKnown {
				continue
			}
			word := firstWord.FindString(comment)
			if likeness(word, "ignore") < 0.7 && likeness(word, "external") < 0.7 {
				continue
			}
			at := r.fset.File(file.tree.FileStart).LineStart(line)
			r.add("FLOW000", isDoubtful, place{file, nil, at, token.Pos(int(at))}, "", nil, text{
				`"// flow: ` + comment + `" does nothing`,
				"a comment has to name the rules it is about, so that it hides no others",
				"write // flow: ignore FLOW001, or // flow: external for a state that other code handles",
			})
		}
	}
}

// likeness is 1 for the same text and 0 for texts that have nothing in common.
func likeness(a, b string) float64 {
	if a == "" || b == "" {
		return 0
	}
	before := make([]int, len(b)+1)
	for place := range len(a) {
		row := make([]int, len(b)+1)
		for other := range len(b) {
			if a[place] == b[other] {
				row[other+1] = before[other] + 1
			} else {
				row[other+1] = max(row[other], before[other+1])
			}
		}
		before = row
	}
	return 2 * float64(before[len(b)]) / float64(len(a)+len(b))
}
