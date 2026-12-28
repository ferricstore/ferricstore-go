package ferricstore

import (
	"bytes"
	"errors"
	"fmt"
	"go/ast"
	"go/format"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"unicode"
)

const documentationModule = "github.com/ferricstore/ferricstore-go"

// documentationPrelude declares the names that short examples use without
// declaring them, so that they can show the call and not its preparation. A
// complete program, one that starts with "package main", gets no prelude.
const documentationPrelude = `
var (
	ctx      context.Context
	client   *ferricstore.Client
	queue    *ferricstore.Queue
	workflow *ferricstore.Workflow
	worker   *ferricstore.QueueWorker
	job      ferricstore.ClaimedItem
	jobs     []ferricstore.ClaimedItem
	record   *ferricstore.FlowRecord
	pubsub   *ferricstore.PubSub
	tlsConfig *tls.Config
	password string
	token    string
	now      = time.Now()
)

func encodeVideo(context.Context, any) (string, error) { return "", nil }
func chargeCard(context.Context, any) (string, error)  { return "", nil }
func sendEmail(context.Context, any) error              { return nil }
func handle(any)                                        {}
func startNode(*testing.T, ...string) *ferricstore.Client { return nil }
`

// documentationImports are the standard packages a short example may use.
var documentationImports = []string{
	"bytes", "context", "crypto/tls", "crypto/x509", "encoding/json", "errors", "fmt",
	"io", "log/slog", "math", "net", "net/http", "net/url", "os", "os/signal", "slices", "strconv",
	"strings", "sync", "syscall", "testing", "time",
}

type documentationSnippet struct {
	// name says where the snippet is, as file:line for a guide.
	name string
	code string
}

// TestDocumentationExamplesCompile type-checks every Go example in the README,
// the guides and the doc comments against the package as it is now.
func TestDocumentationExamplesCompile(t *testing.T) {
	snippets := append(guideSnippets(t), commentSnippets(t)...)
	if len(snippets) == 0 {
		t.Fatal("found no documentation examples")
	}
	files := token.NewFileSet()
	packages := documentationImporter(t, files, snippets)
	for index, snippet := range snippets {
		if err := checkDocumentationSnippet(files, packages, index, snippet.code); err != nil {
			t.Errorf("%s does not compile: %v\n%s", snippet.name, err, snippet.code)
			continue
		}
		formatted, err := format.Source([]byte(snippet.code))
		if err != nil {
			t.Errorf("%s cannot be formatted: %v", snippet.name, err)
		} else if strings.TrimSpace(string(formatted)) != strings.TrimSpace(snippet.code) {
			t.Errorf("%s is not formatted as gofmt does it; write\n%s", snippet.name, formatted)
		}
	}
	t.Logf("compiled %d documentation examples", len(snippets))
}

func TestDocumentationSnippetCheckFindsMistakes(t *testing.T) {
	snippets := []documentationSnippet{
		{"unknown method", "client.Craete(ctx, \"order-1\", ferricstore.CreateOptions{})"},
		{"unknown option", "_ = ferricstore.CreateOptions{Tipe: \"email\"}"},
		{"wrong result", "record, err := client.KV().Get(ctx)"},
		{"syntax", "client.KV().Get(ctx, \"a\""},
		{"unused variable in a program", "package main\n\nfunc main() { unused := 1 }"},
	}
	files := token.NewFileSet()
	packages := documentationImporter(t, files, snippets)
	for index, snippet := range snippets {
		if checkDocumentationSnippet(files, packages, index, snippet.code) == nil {
			t.Errorf("%s passed the check", snippet.name)
		}
	}
}

func checkDocumentationSnippet(files *token.FileSet, packages types.Importer, index int, code string) error {
	program := strings.HasPrefix(strings.TrimSpace(code), "package ")
	name := fmt.Sprintf("example%d.go", index)
	var parsed []*ast.File
	if program {
		file, err := parser.ParseFile(files, name, code, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		parsed = append(parsed, file)
	} else {
		var header strings.Builder
		header.WriteString("package example\n\nimport (\n\tferricstore \"" + documentationModule + "\"\n")
		for _, path := range documentationImports {
			fmt.Fprintf(&header, "\t%q\n", path)
		}
		header.WriteString(")\n")
		prelude, err := parser.ParseFile(files, "prelude"+name, header.String()+documentationPrelude, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		// An example is a list of statements, or else a list of declarations.
		file, err := parser.ParseFile(files, name,
			header.String()+"func example() error {\n//line example.go:1\n"+code+"\nreturn nil\n}\n", parser.SkipObjectResolution)
		if err != nil {
			var declarationErr error
			file, declarationErr = parser.ParseFile(files, name,
				header.String()+"//line example.go:1\n"+code+"\n", parser.SkipObjectResolution)
			if declarationErr != nil {
				return err
			}
		}
		parsed = append(parsed, prelude, file)
	}
	var problems []error
	config := types.Config{
		Importer: packages,
		Error: func(err error) {
			var typeErr types.Error
			if errors.As(err, &typeErr) && typeErr.Soft && !program {
				return // an unused result or import is fine in a fragment
			}
			problems = append(problems, err)
		},
	}
	_, err := config.Check("example", files, parsed, nil)
	if len(problems) == 0 && err != nil {
		var typeErr types.Error
		if !errors.As(err, &typeErr) || !typeErr.Soft {
			problems = append(problems, err)
		}
	}
	return errors.Join(problems...)
}

// documentationImporter reads the compiled form of this package and of every
// package the examples import from the build cache of the go command.
func documentationImporter(t *testing.T, files *token.FileSet, snippets []documentationSnippet) types.Importer {
	t.Helper()
	imports := map[string]bool{documentationModule: true}
	for _, path := range documentationImports {
		imports[path] = true
	}
	for _, snippet := range snippets {
		file, err := parser.ParseFile(token.NewFileSet(), "", snippet.code, parser.ImportsOnly)
		if err != nil {
			continue
		}
		for _, spec := range file.Imports {
			imports[strings.Trim(spec.Path.Value, `"`)] = true
		}
	}
	arguments := []string{"list", "-export", "-deps", "-f", "{{if .Export}}{{.ImportPath}}={{.Export}}{{end}}"}
	for path := range imports {
		arguments = append(arguments, path)
	}
	sort.Strings(arguments[5:])
	command := exec.Command("go", arguments...)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	if err != nil {
		t.Fatalf("list the packages the examples import: %v\n%s", err, stderr.String())
	}
	exports := make(map[string]string)
	for _, line := range strings.Split(string(output), "\n") {
		if path, file, ok := strings.Cut(line, "="); ok {
			exports[path] = file
		}
	}
	return importer.ForCompiler(files, "gc", func(path string) (io.ReadCloser, error) {
		file, ok := exports[path]
		if !ok {
			return nil, fmt.Errorf("package %q is not available to the examples", path)
		}
		return os.Open(file)
	})
}

// commentSnippets returns the indented code of every exported doc comment. A
// block that starts with "$ " shows a shell command and is left out.
func commentSnippets(t *testing.T) []documentationSnippet {
	t.Helper()
	var snippets []documentationSnippet
	add := func(name, doc string) {
		for index, code := range docCodeBlocks(doc) {
			if !strings.HasPrefix(strings.TrimSpace(code), "$ ") {
				snippets = append(snippets, documentationSnippet{fmt.Sprintf("%s, example %d", name, index+1), code})
			}
		}
	}
	files := token.NewFileSet()
	for _, file := range packageFiles(t, files, false) {
		add(files.Position(file.Package).Filename+", package comment", file.Doc.Text())
	}
	for _, item := range exportedItems(t, files) {
		add(fmt.Sprintf("%s: %s", item.position, item.name), item.doc)
	}
	return snippets
}

var goFence = regexp.MustCompile("(?ms)^```go\n(.*?)^```$")

func guideSnippets(t *testing.T) []documentationSnippet {
	t.Helper()
	var snippets []documentationSnippet
	for _, path := range documentationPages(t) {
		contents, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, match := range goFence.FindAllSubmatchIndex(contents, -1) {
			line := bytes.Count(contents[:match[0]], []byte("\n")) + 1
			snippets = append(snippets, documentationSnippet{fmt.Sprintf("%s:%d", path, line), string(contents[match[2]:match[3]])})
		}
	}
	return snippets
}

// documentationPages lists the README and every guide under docs.
func documentationPages(t *testing.T) []string {
	t.Helper()
	pages := []string{"README.md"}
	err := filepath.WalkDir("docs", func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr == nil && !entry.IsDir() && strings.HasSuffix(path, ".md") {
			pages = append(pages, path)
		}
		return walkErr
	})
	if err != nil {
		t.Fatal(err)
	}
	return pages
}

var (
	markdownFence   = regexp.MustCompile("(?ms)^```.*?^```$")
	markdownLink    = regexp.MustCompile(`\]\(([^)\s]+)\)`)
	markdownHeading = regexp.MustCompile(`(?m)^#+ +(.+)$`)
)

// TestDocumentationLinksLeadSomewhere checks the links between the README, the
// guides and other files of the repository, headings included.
func TestDocumentationLinksLeadSomewhere(t *testing.T) {
	checked := 0
	for _, page := range documentationPages(t) {
		contents, err := os.ReadFile(page)
		if err != nil {
			t.Fatal(err)
		}
		for _, match := range markdownLink.FindAllSubmatch(markdownFence.ReplaceAll(contents, nil), -1) {
			link := string(match[1])
			if strings.Contains(link, "://") {
				continue
			}
			checked++
			path, heading, _ := strings.Cut(link, "#")
			target := page
			if path != "" {
				target = filepath.Join(filepath.Dir(page), filepath.FromSlash(path))
			}
			if _, err := os.Stat(target); err != nil {
				t.Errorf("%s links to %s, which does not exist", page, link)
				continue
			}
			if heading != "" && !hasMarkdownHeading(t, target, heading) {
				t.Errorf("%s links to %s, which has no such heading", page, link)
			}
		}
	}
	if checked == 0 {
		t.Fatal("found no links between the documentation pages")
	}
}

// hasMarkdownHeading says whether a page has the heading that GitHub gives this
// anchor: lower case, hyphens for spaces, and no punctuation.
func hasMarkdownHeading(t *testing.T, page, anchor string) bool {
	t.Helper()
	contents, err := os.ReadFile(page)
	if err != nil {
		t.Fatal(err)
	}
	for _, match := range markdownHeading.FindAllSubmatch(markdownFence.ReplaceAll(contents, nil), -1) {
		slug := strings.Map(func(r rune) rune {
			switch {
			case r == ' ' || r == '-':
				return '-'
			case r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r):
				return unicode.ToLower(r)
			}
			return -1
		}, strings.TrimSpace(string(match[1])))
		if slug == anchor {
			return true
		}
	}
	return false
}
