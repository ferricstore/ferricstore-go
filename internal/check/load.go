package check

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// sdkPath is the import path of the SDK, whose functions the checker knows.
const sdkPath = "github.com/ferricstore/ferricstore-go"

// inputError is a problem with what the checker was given, and not a mistake in
// a workflow. The command ends with code 2 then.
type inputError struct{ text string }

func (e *inputError) Error() string { return e.text }

// listed is what "go list" says about one package.
type listed struct {
	ImportPath string
	Dir        string
	GoFiles    []string
	CgoFiles   []string
	Imports    []string
	ImportMap  map[string]string
	Export     string
	Standard   bool
	DepOnly    bool
	Module     *struct {
		Main      bool
		GoVersion string
	}
	Error *struct{ Err string }
}

// own says whether the source of the package belongs to the project.
func (p *listed) own() bool {
	return !p.Standard && p.ImportPath != sdkPath && (p.Module == nil || p.Module.Main)
}

// sourceFile is one file of the project.
type sourceFile struct {
	tree *ast.File
	// label is the path as it is shown.
	label string
	text  []byte
	// comments holds the texts after "flow:", by line.
	comments map[int]string
	parents  map[ast.Node]ast.Node
}

// program is the code of the project with its types.
type program struct {
	fset  *token.FileSet
	files []*sourceFile
	// byPosition finds the file of a position.
	byPosition map[*token.File]*sourceFile
	info       *types.Info
	// packages are those of the project.
	packages map[*types.Package]bool
	// functions are the declarations of the project.
	functions map[*types.Func]*ast.FuncDecl
	index     *index
	// steps counts what one question about a value looked at, and asked how many
	// of its parts are being answered.
	steps, asked int
	// answers are the return statements of a function, and implementations the
	// only method behind one of an interface. Both are looked for once.
	answers         map[ast.Node][]*ast.ReturnStmt
	implementations map[*types.Func]*types.Func
}

// load reads the packages that the patterns name, as "go build" does, with
// everything of the same project that they use.
func load(patterns []string) (*program, error) {
	packages, err := list("", patterns)
	if err != nil {
		return nil, err
	}
	named := false
	for _, found := range packages {
		if found.DepOnly {
			continue
		}
		named = true
		if found.Error != nil && len(found.GoFiles) == 0 && !strings.Contains(found.Error.Err, "build constraints") {
			return nil, &inputError{strings.TrimSpace(found.Error.Err)}
		}
	}
	if !named {
		return nil, &inputError{"no Go package in " + strings.Join(patterns, " ")}
	}
	return newProgram(packages, os.ReadFile)
}

// list asks the go command for the packages, seen from a folder.
func list(folder string, patterns []string) ([]*listed, error) {
	arguments := append([]string{
		"list", "-e", "-deps", "-export",
		"-json=ImportPath,Dir,GoFiles,CgoFiles,Imports,ImportMap,Export,Standard,DepOnly,Module,Error", "--",
	}, patterns...)
	command := exec.Command("go", arguments...)
	command.Dir = folder
	var answer, complaint bytes.Buffer
	command.Stdout, command.Stderr = &answer, &complaint
	if err := command.Run(); err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return nil, &inputError{`the "go" command is needed to find the packages, and it is not in PATH`}
		}
		if answer.Len() == 0 {
			return nil, &inputError{strings.TrimSpace(complaint.String())}
		}
	}
	var packages []*listed
	decoder := json.NewDecoder(&answer)
	for {
		found := new(listed)
		if err := decoder.Decode(found); errors.Is(err, io.EOF) {
			return packages, nil
		} else if err != nil {
			return nil, fmt.Errorf("read the answer of go list: %w", err)
		}
		packages = append(packages, found)
	}
}

// newProgram reads and types the packages of the project. They come after those
// that they import.
func newProgram(packages []*listed, read func(string) ([]byte, error)) (*program, error) {
	p := &program{
		fset: token.NewFileSet(),
		info: &types.Info{
			Types:      map[ast.Expr]types.TypeAndValue{},
			Defs:       map[*ast.Ident]types.Object{},
			Uses:       map[*ast.Ident]types.Object{},
			Selections: map[*ast.SelectorExpr]*types.Selection{},
		},
		byPosition: map[*token.File]*sourceFile{},
		packages:   map[*types.Package]bool{},
		functions:  map[*types.Func]*ast.FuncDecl{},

		answers:         map[ast.Node][]*ast.ReturnStmt{},
		implementations: map[*types.Func]*types.Func{},
	}
	exports := map[string]string{}
	for _, found := range packages {
		if found.Export != "" {
			exports[found.ImportPath] = found.Export
		}
	}
	resolver := &resolver{typed: map[string]*types.Package{}}
	resolver.compiled = importer.ForCompiler(p.fset, "gc", func(path string) (io.ReadCloser, error) {
		file, ok := exports[path]
		if !ok {
			return nil, fmt.Errorf("package %s was not built", path)
		}
		return os.Open(file)
	})
	for _, found := range withWorkflows(packages) {
		if err := p.add(found, resolver, read); err != nil {
			return nil, err
		}
	}
	slices.SortFunc(p.files, func(a, b *sourceFile) int { return strings.Compare(a.label, b.label) })
	p.index = newIndex(p)
	return p, nil
}

// withWorkflows returns the packages of the project that matter: those that use
// the SDK, and those that they use.
func withWorkflows(packages []*listed) []*listed {
	uses := map[string]bool{sdkPath: true}
	needed := map[string]bool{}
	for _, found := range packages {
		uses[found.ImportPath] = uses[found.ImportPath] || slices.ContainsFunc(found.Imports, func(path string) bool { return uses[path] })
		needed[found.ImportPath] = uses[found.ImportPath] && found.own()
	}
	for _, found := range slices.Backward(packages) {
		if needed[found.ImportPath] {
			for _, path := range found.Imports {
				needed[path] = true
			}
		}
	}
	return slices.DeleteFunc(slices.Clone(packages), func(found *listed) bool {
		return !found.own() || !needed[found.ImportPath]
	})
}

func (p *program) add(found *listed, resolver *resolver, read func(string) ([]byte, error)) error {
	var trees []*ast.File
	for _, name := range slices.Concat(found.GoFiles, found.CgoFiles) {
		file, err := p.parse(filepath.Join(found.Dir, name), read)
		if err != nil {
			return err
		}
		p.files = append(p.files, file)
		p.byPosition[p.fset.File(file.tree.FileStart)] = file
		trees = append(trees, file.tree)
	}
	var mistake error
	resolver.renamed = found.ImportMap
	config := types.Config{
		Importer:    resolver,
		FakeImportC: true,
		Error: func(err error) {
			if mistake == nil {
				mistake = err
			}
		},
	}
	if found.Module != nil && found.Module.GoVersion != "" {
		config.GoVersion = "go" + found.Module.GoVersion
	}
	typed, _ := config.Check(found.ImportPath, p.fset, trees, p.info)
	if mistake != nil {
		return &inputError{"the code does not compile: " + p.relative(mistake)}
	}
	resolver.typed[found.ImportPath] = typed
	p.packages[typed] = true
	for _, tree := range trees {
		for _, declaration := range tree.Decls {
			if function, ok := declaration.(*ast.FuncDecl); ok && function.Body != nil {
				if object, ok := p.info.Defs[function.Name].(*types.Func); ok {
					p.functions[object] = function
				}
			}
		}
	}
	return nil
}

func (p *program) relative(mistake error) string {
	var typed types.Error
	if !errors.As(mistake, &typed) {
		return mistake.Error()
	}
	position := typed.Fset.Position(typed.Pos)
	return fmt.Sprintf("%s:%d:%d: %s", label(position.Filename), position.Line, position.Column, typed.Msg)
}

var flowComment = regexp.MustCompile(`^//\s*flow:\s*(.*?)\s*$`)

func (p *program) parse(path string, read func(string) ([]byte, error)) (*sourceFile, error) {
	text, err := read(path)
	if err != nil {
		return nil, &inputError{err.Error()}
	}
	tree, err := parser.ParseFile(p.fset, path, text, parser.ParseComments|parser.SkipObjectResolution)
	if err != nil {
		return nil, &inputError{"not Go: " + strings.Replace(err.Error(), path, label(path), 1)}
	}
	file := &sourceFile{tree: tree, label: label(path), text: text, comments: map[int]string{}, parents: parentsIn(tree)}
	for _, group := range tree.Comments {
		for _, comment := range group.List {
			if match := flowComment.FindStringSubmatch(comment.Text); match != nil {
				file.comments[p.fset.Position(comment.Pos()).Line] = match[1]
			}
		}
	}
	return file, nil
}

// label is the path as people write it: from the current directory, if it is
// inside.
func label(path string) string {
	here, err := os.Getwd()
	if err != nil {
		return path
	}
	short, err := filepath.Rel(here, path)
	if err != nil || strings.HasPrefix(short, "..") {
		return path
	}
	return filepath.ToSlash(short)
}

func parentsIn(tree *ast.File) map[ast.Node]ast.Node {
	parents := map[ast.Node]ast.Node{}
	var around []ast.Node
	ast.Inspect(tree, func(node ast.Node) bool {
		if node == nil {
			around = around[:len(around)-1]
			return true
		}
		if len(around) > 0 {
			parents[node] = around[len(around)-1]
		}
		around = append(around, node)
		return true
	})
	return parents
}

// resolver finds the types of an imported package: those of the project from its
// source, and the others from what the compiler wrote.
type resolver struct {
	compiled types.Importer
	typed    map[string]*types.Package
	renamed  map[string]string
}

func (r *resolver) Import(path string) (*types.Package, error) {
	if actual, ok := r.renamed[path]; ok {
		path = actual
	}
	if typed, ok := r.typed[path]; ok {
		return typed, nil
	}
	return r.compiled.Import(path)
}

// fileOf returns the file that holds a node.
func (p *program) fileOf(node ast.Node) *sourceFile {
	return p.byPosition[p.fset.File(node.Pos())]
}

func (p *program) line(position token.Pos) int { return p.fset.Position(position).Line }

// code returns a node as it is written, on one line and not too long.
func (p *program) code(node ast.Node) string {
	file := p.fileOf(node)
	if file == nil {
		return ""
	}
	text := string(file.text[node.Pos()-file.tree.FileStart : node.End()-file.tree.FileStart])
	text = strings.Join(strings.Fields(text), " ")
	if len(text) > 80 {
		text = strings.TrimSpace(text[:77]) + "..."
	}
	return text
}
