package check

import (
	"go/ast"
	"go/token"
	"go/types"
)

// function is one of the project, or a function literal in it.
type function struct {
	node  ast.Node // *ast.FuncDecl or *ast.FuncLit
	scope *scope
}

func (f function) body() *ast.BlockStmt {
	if declared, ok := f.node.(*ast.FuncDecl); ok {
		return declared.Body
	}
	return f.node.(*ast.FuncLit).Body
}

func (f function) kind() *ast.FuncType {
	if declared, ok := f.node.(*ast.FuncDecl); ok {
		return declared.Type
	}
	return f.node.(*ast.FuncLit).Type
}

// returned lists the return statements of a function, without those of the
// functions that are made in it.
func (p *program) returned(of function) []*ast.ReturnStmt {
	if found, ok := p.answers[of.node]; ok {
		return found
	}
	var found []*ast.ReturnStmt
	ast.Inspect(of.body(), func(node ast.Node) bool {
		switch node := node.(type) {
		case *ast.FuncLit:
			return false
		case *ast.ReturnStmt:
			found = append(found, node)
		}
		return true
	})
	p.answers[of.node] = found
	return found
}

// callee returns the function of the project that a call runs, with what the
// call gives to its parameters. It is nil when that is not one, or not sure.
func (p *program) callee(call *ast.CallExpr, around *scope, depth int) *function {
	if depth > maxDepth {
		return nil
	}
	found := p.functionsOf(value{call.Fun, around}, depth+1)
	if len(found) != 1 {
		return nil
	}
	made := found[0]
	given := map[types.Object]value{}
	place := 0
	for _, field := range made.kind().Params.List {
		_, variadic := field.Type.(*ast.Ellipsis)
		for _, name := range field.Names {
			if object := p.info.Defs[name]; object != nil {
				given[object] = value{nil, around}
				if !variadic && !call.Ellipsis.IsValid() && place < len(call.Args) {
					given[object] = value{call.Args[place], around}
				}
			}
			place++
		}
		if len(field.Names) == 0 {
			place++
		}
	}
	return &function{made.node, &scope{made.scope, given}}
}

// functionsOf finds the functions of the project that an expression stands for.
func (p *program) functionsOf(given value, depth int) []function {
	if depth > maxDepth {
		return nil
	}
	if declared := p.functionNamed(given.expr); declared != nil {
		return p.declared(declared, given)
	}
	var found []function
	for _, each := range p.follow(given, depth+1).values {
		if literal, ok := each.expr.(*ast.FuncLit); ok {
			found = append(found, function{literal, each.scope})
		} else if declared := p.functionNamed(each.expr); declared != nil {
			found = append(found, p.declared(declared, each)...)
		}
	}
	return found
}

func (p *program) declared(declared *types.Func, given value) []function {
	node := p.functions[declared]
	if node == nil {
		node = p.functions[p.onlyImplementation(declared)]
	}
	if node == nil {
		return nil
	}
	inner := &scope{given: map[types.Object]value{}}
	if node.Recv != nil && len(node.Recv.List) == 1 && len(node.Recv.List[0].Names) == 1 {
		if selector, ok := ast.Unparen(given.expr).(*ast.SelectorExpr); ok {
			inner.given[p.info.Defs[node.Recv.List[0].Names[0]]] = value{selector.X, given.scope}
		}
	}
	return []function{{node, inner}}
}

// onlyImplementation returns the method behind a method of an interface, when
// the project has just one type for that interface.
func (p *program) onlyImplementation(method *types.Func) *types.Func {
	found, ok := p.implementations[method]
	if !ok {
		found = p.implementation(method)
		p.implementations[method] = found
	}
	return found
}

func (p *program) implementation(method *types.Func) *types.Func {
	receiver := method.Signature().Recv()
	if receiver == nil || !p.packages[method.Pkg()] {
		return nil
	}
	wanted, ok := receiver.Type().Underlying().(*types.Interface)
	if !ok {
		return nil
	}
	var only *types.Func
	for owner := range p.packages {
		for _, name := range owner.Scope().Names() {
			named, ok := owner.Scope().Lookup(name).(*types.TypeName)
			if !ok || named.IsAlias() || types.IsInterface(named.Type()) {
				continue
			}
			pointer := types.NewPointer(named.Type())
			if !types.Implements(pointer, wanted) {
				continue
			}
			object, _, _ := types.LookupFieldOrMethod(pointer, true, method.Pkg(), method.Name())
			if found, ok := object.(*types.Func); ok {
				if only != nil {
					return nil
				}
				only = found
			}
		}
	}
	return only
}

// origin tells values apart by where they come from: it goes from a parameter to
// what the first caller gave.
func (p *program) origin(given value) token.Pos {
	for range maxDepth {
		name, ok := ast.Unparen(given.expr).(*ast.Ident)
		if !ok {
			break
		}
		object := p.info.ObjectOf(name)
		if bound, ok := given.scope.lookup(object); ok && bound.expr != nil {
			given = bound
		} else if object != nil {
			return object.Pos()
		} else {
			break
		}
	}
	return given.expr.Pos()
}
