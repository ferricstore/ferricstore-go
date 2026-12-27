package check

import (
	"encoding/json"
	"fmt"
	"go/parser"
	"go/token"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// prelude is put before the code of a test.
const prelude = `package main

import "context"
import "github.com/ferricstore/ferricstore-go"
`

const declarations = `
type W = ferricstore.WorkflowContext
type Outcome = ferricstore.Outcome

var _ context.Context
var client = ferricstore.NewClient("127.0.0.1:6388")
var flows = ferricstore.NewWorkflowClient(client)
`

// built is what "go list" says about the SDK, and about the libraries and the
// standard packages that the tests use. The compiler is asked for it once.
//
// The libraries are stubs with the names and types of the real ones, in
// testdata/shop/stubs.
var built = sync.OnceValues(func() ([]*listed, error) {
	found, err := list("testdata/shop", []string{"."})
	if err != nil {
		return nil, err
	}
	for _, each := range found {
		if each.Error != nil {
			return nil, fmt.Errorf("%s: %s", each.ImportPath, each.Error.Err)
		}
	}
	return slices.DeleteFunc(found, func(each *listed) bool { return each.ImportPath == "example.com/shop" }), nil
})

// checked is what one run said.
type checked struct {
	t      *testing.T
	report *report
	files  map[string]string
}

// checkFiles checks a program. The name of a file has its package in front:
// "shipping/ship.go".
func checkFiles(t *testing.T, files map[string]string, external ...string) *checked {
	t.Helper()
	t.Parallel()
	return checkFilesAgain(t, files, external...)
}

func checkFilesAgain(t *testing.T, files map[string]string, external ...string) *checked {
	t.Helper()
	packages, err := built()
	if err != nil {
		t.Fatal(err)
	}
	packages = slices.Clone(packages)
	packages = append(packages, projectOf(t, files)...)
	loaded, err := newProgram(packages, func(path string) ([]byte, error) { return []byte(files[filepath.ToSlash(path)]), nil })
	if err != nil {
		t.Fatal(err)
	}
	return &checked{t, check(findFlows(loaded), external), files}
}

// projectOf makes the packages of the files. Each comes after those it needs.
func projectOf(t *testing.T, files map[string]string) []*listed {
	t.Helper()
	made := map[string]*listed{}
	for name, text := range files {
		folder := filepath.ToSlash(filepath.Dir(name))
		if made[folder] == nil {
			made[folder] = &listed{ImportPath: "example.com/shop/" + folder, Dir: folder}
		}
		made[folder].GoFiles = append(made[folder].GoFiles, filepath.Base(name))
		tree, err := parser.ParseFile(token.NewFileSet(), name, text, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, each := range tree.Imports {
			path, err := strconv.Unquote(each.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			made[folder].Imports = append(made[folder].Imports, path)
		}
	}
	var order []*listed
	var add func(*listed)
	add = func(one *listed) {
		if slices.Contains(order, one) {
			return
		}
		for _, path := range one.Imports {
			if needed := made[strings.TrimPrefix(path, "example.com/shop/")]; needed != nil {
				add(needed)
			}
		}
		slices.Sort(one.GoFiles)
		order = append(order, one)
	}
	for _, folder := range slices.Sorted(maps.Keys(made)) {
		add(made[folder])
	}
	return order
}

// source puts the imports of a test, which are its first lines, where they
// belong.
func source(code string) string {
	var imports, rest []string
	for _, line := range strings.Split(code, "\n") {
		if strings.HasPrefix(line, "import ") {
			imports = append(imports, line)
		} else {
			rest = append(rest, line)
		}
	}
	return prelude + strings.Join(imports, "\n") + "\n" + declarations + strings.Join(rest, "\n")
}

// checkCode checks a program with one file.
func checkCode(t *testing.T, code string, external ...string) *checked {
	t.Helper()
	return checkFiles(t, map[string]string{"app/main.go": source(code)}, external...)
}

// checkAgain does the same, once more in a test.
func checkAgain(t *testing.T, code string, external ...string) *checked {
	t.Helper()
	return checkFilesAgain(t, map[string]string{"app/main.go": source(code)}, external...)
}

// found lists the diagnostics as "FLOW001 error charge".
func (c *checked) found() []string {
	all := []string{}
	for _, each := range c.report.diagnostics {
		state := ""
		if each.State != nil {
			state = " " + *each.State
		}
		all = append(all, each.Code+" "+each.Severity+state)
	}
	return all
}

func (c *checked) finds(want ...string) *checked {
	c.t.Helper()
	if got := c.found(); !slices.Equal(got, append([]string{}, want...)) {
		c.t.Errorf("found %q, want %q\n%s", got, want, c.report.asText())
	}
	return c
}

// only returns the one diagnostic there is.
func (c *checked) only(want string) diagnostic {
	c.t.Helper()
	c.finds(want)
	if len(c.report.diagnostics) != 1 {
		c.t.FailNow()
	}
	return c.report.diagnostics[0]
}

// goes checks where a state leads: "ship | failed".
func (c *checked) goes(want map[string]string) *checked {
	c.t.Helper()
	for _, view := range c.report.views {
		for _, state := range view.States {
			got := strings.TrimPrefix(state.ways(), " -> ")
			if expected, ok := want[state.State]; ok && got != expected {
				c.t.Errorf("%q goes to %q, want %q", state.State, got, expected)
			}
		}
	}
	return c
}

// notChecked checks how many places cannot be read.
func (c *checked) notChecked(want int) *checked {
	c.t.Helper()
	if got := len(c.report.unread); got != want {
		c.t.Errorf("%d places cannot be read, want %d: %v", got, want, c.report.unread)
	}
	return c
}

// isAt checks that a diagnostic points to the line with a mark.
func (c *checked) isAt(one diagnostic, mark string) {
	c.t.Helper()
	lines := strings.Split(c.files[one.File], "\n")
	if one.Line < 1 || one.Line > len(lines) || !strings.Contains(lines[one.Line-1], mark) {
		c.t.Errorf("%s:%d is not the line with %q", one.File, one.Line, mark)
	}
}

func contains(t *testing.T, text string, parts ...string) {
	t.Helper()
	for _, part := range parts {
		if !strings.Contains(text, part) {
			t.Errorf("%q is not in %q", part, text)
		}
	}
}

func lacks(t *testing.T, text string, parts ...string) {
	t.Helper()
	for _, part := range parts {
		if strings.Contains(text, part) {
			t.Errorf("%q is in %q", part, text)
		}
	}
}

func decoded(t *testing.T, text string) map[string]any {
	t.Helper()
	var data map[string]any
	if err := json.Unmarshal([]byte(text), &data); err != nil {
		t.Fatal(err)
	}
	return data
}
