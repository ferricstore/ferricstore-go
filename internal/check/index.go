package check

import (
	"go/ast"
	"go/token"
	"go/types"
)

// assignment is one place where a variable or a field gets a value.
type assignment struct {
	// from is the expression it comes from; nil when nobody can tell.
	from ast.Expr
	// part says which part of it.
	part part
}

type part int

const (
	whole part = iota
	rangeKey
	rangeValue
)

// index says where each variable gets its values, and where each function is
// called.
type index struct {
	assigned map[types.Object][]assignment
	// set holds what "opts.State = x" gives to the fields of a variable.
	set map[types.Object]map[string][]ast.Expr
	// addressed are the variables that other code may set: "decide(&next)".
	addressed map[types.Object]bool
	// callers are the calls of a function of the project.
	callers  map[*types.Func][]*ast.CallExpr
	calls    []*ast.CallExpr
	literals []*ast.CompositeLit
	// owners finds the function that a parameter belongs to, and its place.
	owners map[types.Object]parameter
}

type parameter struct {
	function *types.Func
	place    int
	variadic bool
}

func newIndex(p *program) *index {
	built := &index{
		assigned:  map[types.Object][]assignment{},
		set:       map[types.Object]map[string][]ast.Expr{},
		addressed: map[types.Object]bool{},
		callers:   map[*types.Func][]*ast.CallExpr{},
		owners:    map[types.Object]parameter{},
	}
	for function := range p.functions {
		signature := function.Signature()
		if receiver := signature.Recv(); receiver != nil {
			built.owners[receiver] = parameter{function, -1, false}
		}
		for place := range signature.Params().Len() {
			variadic := signature.Variadic() && place == signature.Params().Len()-1
			built.owners[signature.Params().At(place)] = parameter{function, place, variadic}
		}
	}
	for _, file := range p.files {
		ast.Inspect(file.tree, func(node ast.Node) bool {
			built.note(p, node)
			return true
		})
	}
	return built
}

func (x *index) note(p *program, node ast.Node) {
	switch node := node.(type) {
	case *ast.CallExpr:
		x.calls = append(x.calls, node)
		if function := p.called(node); function != nil {
			x.callers[function] = append(x.callers[function], node)
		}
	case *ast.CompositeLit:
		x.literals = append(x.literals, node)
		x.noteFields(p, node)
	case *ast.AssignStmt:
		x.noteAssignment(p, node)
	case *ast.ValueSpec:
		for place, name := range node.Names {
			switch {
			case len(node.Values) == len(node.Names):
				x.give(p, name, assignment{from: node.Values[place]})
			case len(node.Values) == 1:
				x.give(p, name, partOfMany(place, node.Values[0]))
			}
		}
	case *ast.RangeStmt:
		if node.Key != nil {
			x.give(p, node.Key, assignment{node.X, rangeKey})
		}
		if node.Value != nil {
			x.give(p, node.Value, assignment{node.X, rangeValue})
		}
	case *ast.IncDecStmt:
		x.give(p, node.X, assignment{})
	case *ast.UnaryExpr:
		// "flag.StringVar(&state, ...)" may write anything into it.
		if node.Op == token.AND {
			if object := p.variable(node.X); object != nil {
				if _, isStruct := object.Type().Underlying().(*types.Struct); !isStruct {
					x.addressed[object] = true
					x.assigned[object] = append(x.assigned[object], assignment{})
				}
			}
		}
	}
}

func (x *index) noteAssignment(p *program, node *ast.AssignStmt) {
	for place, target := range node.Lhs {
		switch {
		case node.Tok != token.ASSIGN && node.Tok != token.DEFINE:
			x.give(p, target, assignment{})
		case len(node.Lhs) == len(node.Rhs):
			x.give(p, target, assignment{from: node.Rhs[place]})
		default:
			x.give(p, target, partOfMany(place, node.Rhs[0]))
		}
	}
}

// partOfMany is what "value, ok := table[key]" gives to each side. Of a call
// with several results only the first is followed.
func partOfMany(place int, from ast.Expr) assignment {
	if place == 0 {
		return assignment{from: from}
	}
	return assignment{}
}

func (x *index) give(p *program, target ast.Expr, given assignment) {
	target = ast.Unparen(target)
	if selector, ok := target.(*ast.SelectorExpr); ok {
		if owner := p.variable(selector.X); owner != nil && given.part == whole {
			if x.set[owner] == nil {
				x.set[owner] = map[string][]ast.Expr{}
			}
			x.set[owner][selector.Sel.Name] = append(x.set[owner][selector.Sel.Name], given.from)
		}
	}
	if object := p.variable(target); object != nil {
		x.assigned[object] = append(x.assigned[object], given)
	}
}

// noteFields notes what "Server{orders: orders}" gives to the fields of a type.
func (x *index) noteFields(p *program, literal *ast.CompositeLit) {
	structure, ok := typeOf(p, literal).(*types.Struct)
	if !ok {
		return
	}
	for place, element := range literal.Elts {
		if pair, ok := element.(*ast.KeyValueExpr); ok {
			if name, ok := pair.Key.(*ast.Ident); ok {
				if field := p.info.Uses[name]; field != nil {
					x.assigned[field] = append(x.assigned[field], assignment{from: pair.Value})
				}
			}
		} else if place < structure.NumFields() {
			field := structure.Field(place)
			x.assigned[field] = append(x.assigned[field], assignment{from: element})
		}
	}
}

// typeOf is the type of an expression without its name and without a pointer.
func typeOf(p *program, node ast.Expr) types.Type {
	found := p.info.TypeOf(node)
	if found == nil {
		return nil
	}
	if pointer, ok := found.Underlying().(*types.Pointer); ok {
		found = pointer.Elem()
	}
	return found.Underlying()
}

// variable returns the variable or the field that an expression names.
func (p *program) variable(node ast.Expr) *types.Var {
	switch node := ast.Unparen(node).(type) {
	case *ast.Ident:
		if object, ok := p.info.ObjectOf(node).(*types.Var); ok {
			return object
		}
	case *ast.SelectorExpr:
		if selection := p.info.Selections[node]; selection != nil {
			if field, ok := selection.Obj().(*types.Var); ok {
				return field.Origin()
			}
			return nil
		}
		if object, ok := p.info.Uses[node.Sel].(*types.Var); ok {
			return object
		}
	}
	return nil
}

// called returns the function or method that a call names, if it names one.
func (p *program) called(call *ast.CallExpr) *types.Func {
	return p.functionNamed(call.Fun)
}

func (p *program) functionNamed(node ast.Expr) *types.Func {
	node = ast.Unparen(node)
	switch generic := node.(type) {
	case *ast.IndexExpr:
		node = generic.X
	case *ast.IndexListExpr:
		node = generic.X
	}
	var object types.Object
	switch node := node.(type) {
	case *ast.Ident:
		object = p.info.Uses[node]
	case *ast.SelectorExpr:
		if selection := p.info.Selections[node]; selection != nil {
			object = selection.Obj()
		} else {
			object = p.info.Uses[node.Sel]
		}
	}
	if function, ok := object.(*types.Func); ok {
		return function.Origin()
	}
	return nil
}
