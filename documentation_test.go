package ferricstore

import (
	"fmt"
	"go/ast"
	"go/doc/comment"
	"go/parser"
	"go/token"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// minimumDocWords is the shortest comment that can say more than the name it
// documents. "Timeout is the timeout." does not help anybody.
const minimumDocWords = 5

// documentedItem is one exported name of the package with its comment.
type documentedItem struct {
	name     string
	position token.Position
	doc      string
	// named is true when Go convention wants the comment to start with the name.
	named bool
	// example is true for an item whose comment, or an Example function, must
	// show what it is used for.
	example bool
}

// TestEveryExportedItemIsDocumented fails for each exported type, function,
// method, struct field, interface method, constant and variable without a
// comment. One comment on a const or var block covers the block.
func TestEveryExportedItemIsDocumented(t *testing.T) {
	files := token.NewFileSet()
	items := exportedItems(t, files)
	if len(items) < 1000 {
		t.Fatalf("found %d exported items; the check no longer sees the package", len(items))
	}
	for _, item := range items {
		words := strings.Fields(item.doc)
		switch {
		case len(words) == 0:
			t.Errorf("%s: %s has no doc comment", item.position, item.name)
		case len(words) < minimumDocWords:
			t.Errorf("%s: the comment on %s is too short to help: %q", item.position, item.name, item.doc)
		case item.named && !startsWithName(words, item.name):
			t.Errorf("%s: the comment on %s must start with its name", item.position, item.name)
		}
	}
}

// TestExportedFunctionsAndOptionsShowAnExample wants an indented code block in
// the comment, or an Example function, for everything a caller calls or fills in.
func TestExportedFunctionsAndOptionsShowAnExample(t *testing.T) {
	examples := exampleFunctionNames(t)
	for _, item := range exportedItems(t, token.NewFileSet()) {
		if !item.example || examples[strings.ReplaceAll(item.name, ".", "_")] {
			continue
		}
		if len(docCodeBlocks(item.doc)) == 0 {
			t.Errorf("%s: %s shows no example of what it is used for", item.position, item.name)
		}
	}
}

var docLink = regexp.MustCompile(`\[\*?((?:[A-Z]\w*\.)?[A-Z]\w*)\]`)

// TestDocCommentLinksLeadSomewhere fails for a [Name] in a comment that go doc
// would show with its brackets, because this package has no such name. Links to
// struct fields and interface methods fail too: only newer Go versions know them.
func TestDocCommentLinksLeadSomewhere(t *testing.T) {
	files := token.NewFileSet()
	items := exportedItems(t, files)
	linkable := make(map[string]bool, len(items))
	for _, item := range items {
		if item.named || !strings.Contains(item.name, ".") {
			linkable[item.name] = true
		}
	}
	for _, file := range packageFiles(t, files, false) {
		if file.Doc != nil {
			items = append(items, documentedItem{name: "package", position: files.Position(file.Pos()), doc: file.Doc.Text()})
		}
	}
	links := 0
	for _, item := range items {
		for _, match := range docLink.FindAllStringSubmatch(item.doc, -1) {
			links++
			if !linkable[match[1]] {
				t.Errorf("%s: the comment on %s links to %s, which is not an exported type, function, method, constant or variable", item.position, item.name, match[0])
			}
		}
	}
	if links == 0 {
		t.Fatal("found no links in the comments")
	}
}

func startsWithName(words []string, name string) bool {
	name = name[strings.LastIndexByte(name, '.')+1:]
	first := words[0]
	if (first == "A" || first == "An" || first == "The") && len(words) > 1 {
		first = words[1]
	}
	return strings.TrimRight(first, ".,:;") == name
}

func docCodeBlocks(doc string) []string {
	var parser comment.Parser
	var blocks []string
	for _, block := range parser.Parse(doc).Content {
		if code, ok := block.(*comment.Code); ok {
			blocks = append(blocks, code.Text)
		}
	}
	return blocks
}

func packageFiles(t *testing.T, files *token.FileSet, test bool) []*ast.File {
	t.Helper()
	paths, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(paths)
	var parsed []*ast.File
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") != test {
			continue
		}
		file, err := parser.ParseFile(files, path, nil, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		parsed = append(parsed, file)
	}
	return parsed
}

func exampleFunctionNames(t *testing.T) map[string]bool {
	t.Helper()
	names := make(map[string]bool)
	for _, file := range packageFiles(t, token.NewFileSet(), true) {
		for _, declaration := range file.Decls {
			function, ok := declaration.(*ast.FuncDecl)
			if !ok || function.Recv != nil {
				continue
			}
			name, ok := strings.CutPrefix(function.Name.Name, "Example")
			if !ok {
				continue
			}
			// ExampleClient_Create_idempotent also documents Client.Create.
			parts := strings.Split(name, "_")
			if last := parts[len(parts)-1]; len(parts) > 1 && last != "" && !ast.IsExported(last) {
				parts = parts[:len(parts)-1]
			}
			names[strings.Join(parts, "_")] = true
		}
	}
	return names
}

func exportedItems(t *testing.T, files *token.FileSet) []documentedItem {
	t.Helper()
	var items []documentedItem
	add := func(position token.Pos, name string, named, example bool, docs ...*ast.CommentGroup) {
		item := documentedItem{name: name, position: files.Position(position), named: named, example: example}
		for _, doc := range docs {
			if text := strings.TrimSpace(doc.Text()); text != "" {
				item.doc = text
				break
			}
		}
		items = append(items, item)
	}
	for _, file := range packageFiles(t, files, false) {
		for _, declaration := range file.Decls {
			switch typed := declaration.(type) {
			case *ast.FuncDecl:
				receiver := receiverTypeName(typed)
				if !typed.Name.IsExported() || (receiver != "" && !ast.IsExported(receiver)) {
					continue
				}
				name := typed.Name.Name
				if receiver != "" {
					name = receiver + "." + name
				}
				add(typed.Pos(), name, true, receiver == "" || takesArguments(typed), typed.Doc)
			case *ast.GenDecl:
				for _, spec := range typed.Specs {
					switch typedSpec := spec.(type) {
					case *ast.TypeSpec:
						if typedSpec.Name.IsExported() {
							name := typedSpec.Name.Name
							_, isStruct := typedSpec.Type.(*ast.StructType)
							add(typedSpec.Pos(), name, true, isStruct && strings.HasSuffix(name, "Options"), typedSpec.Doc, singleSpecDoc(typed))
							addMembers(name, typedSpec.Type, add)
						}
					case *ast.ValueSpec:
						for _, name := range typedSpec.Names {
							if name.IsExported() {
								add(name.Pos(), name.Name, false, false, typedSpec.Doc, typedSpec.Comment, typed.Doc)
							}
						}
					}
				}
			}
		}
	}
	return items
}

func addMembers(owner string, expression ast.Expr, add func(token.Pos, string, bool, bool, ...*ast.CommentGroup)) {
	var fields *ast.FieldList
	switch typed := expression.(type) {
	case *ast.StructType:
		fields = typed.Fields
	case *ast.InterfaceType:
		fields = typed.Methods
	default:
		return
	}
	for _, field := range fields.List {
		for _, name := range field.Names {
			if name.IsExported() {
				add(name.Pos(), fmt.Sprintf("%s.%s", owner, name.Name), false, false, field.Doc, field.Comment)
			}
		}
	}
}

func singleSpecDoc(declaration *ast.GenDecl) *ast.CommentGroup {
	if declaration.Lparen.IsValid() {
		return nil
	}
	return declaration.Doc
}

func receiverTypeName(function *ast.FuncDecl) string {
	if function.Recv == nil || len(function.Recv.List) == 0 {
		return ""
	}
	expression := function.Recv.List[0].Type
	if pointer, ok := expression.(*ast.StarExpr); ok {
		expression = pointer.X
	}
	if name, ok := expression.(*ast.Ident); ok {
		return name.Name
	}
	return ""
}

// takesArguments separates a call that does work from a plain getter such as
// Client.KV or PipelineError.Error, for which one good sentence is enough.
func takesArguments(function *ast.FuncDecl) bool {
	return function.Type.Params != nil && len(function.Type.Params.List) > 0
}
