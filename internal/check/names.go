package check

import (
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"slices"
)

// Names of values that lead in a circle, or through too many places, are not
// followed to their end.
const (
	maxDepth  = 40
	maxValues = 200
)

// scope says what each parameter of the functions around a place was given.
type scope struct {
	outer *scope
	given map[types.Object]value
}

func (s *scope) lookup(object types.Object) (value, bool) {
	for ; s != nil; s = s.outer {
		if found, ok := s.given[object]; ok {
			return found, true
		}
	}
	return value{}, false
}

// value is an expression together with the parameters that it sees.
type value struct {
	expr  ast.Expr
	scope *scope
}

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

// possible is what an expression may stand for.
type possible struct {
	values []value
	// sure is false when only some of them count, as for a variable that is set
	// in several places.
	sure bool
	// open is true when there may be others.
	open bool
}

func unknown() possible { return possible{open: true} }

func (a *possible) add(b possible) {
	a.values = append(a.values, b.values...)
	a.sure = a.sure && b.sure
	a.open = a.open || b.open
	if len(a.values) > maxValues {
		*a = unknown()
	}
}

// values finds everything that an expression may stand for: it goes through
// variables, parameters, fields, tables and functions of the project.
func (p *program) values(given value) possible { return p.follow(given, 0) }

func (p *program) follow(given value, depth int) possible {
	if given.expr == nil || depth > maxDepth {
		return unknown()
	}
	itself := possible{values: []value{given}, sure: true}
	if known := p.info.Types[given.expr]; known.Value != nil {
		return itself
	}
	switch node := given.expr.(type) {
	case *ast.ParenExpr:
		return p.follow(value{node.X, given.scope}, depth+1)
	case *ast.StarExpr:
		return p.follow(value{node.X, given.scope}, depth+1)
	case *ast.UnaryExpr:
		if node.Op == token.AND {
			return p.follow(value{node.X, given.scope}, depth+1)
		}
	case *ast.TypeAssertExpr:
		return p.follow(value{node.X, given.scope}, depth+1)
	case *ast.Ident:
		if object := p.variable(node); object != nil {
			return p.followVariable(object, given, depth)
		}
	case *ast.SelectorExpr:
		if object := p.variable(node); object != nil {
			return p.followField(node, object, given, depth)
		}
	case *ast.IndexExpr:
		if _, isTable := typeOf(p, node.X).(*types.Signature); !isTable {
			return p.oneOf(value{node.X, given.scope}, rangeValue, depth)
		}
	case *ast.CallExpr:
		return p.followCall(node, given, depth)
	}
	return itself
}

func (p *program) followVariable(object *types.Var, given value, depth int) possible {
	if bound, ok := given.scope.lookup(object); ok {
		return p.follow(bound, depth+1)
	}
	if owner, ok := p.index.owners[object]; ok {
		return p.given(owner, depth)
	}
	assigned := p.index.assigned[object]
	if len(assigned) == 0 {
		return possible{values: []value{given}, sure: true}
	}
	found := possible{sure: len(assigned) == 1}
	for _, each := range assigned {
		from := value{each.from, given.scope}
		if each.part == whole {
			found.add(p.follow(from, depth+1))
		} else {
			found.add(p.oneOf(from, each.part, depth))
		}
	}
	return found
}

// given is what the callers of a function give for one of its parameters.
func (p *program) given(owner parameter, depth int) possible {
	callers := p.index.callers[owner.function]
	if len(callers) == 0 || owner.variadic {
		return unknown()
	}
	found := possible{sure: len(callers) == 1}
	for _, call := range callers {
		found.add(p.follow(value{argument(call, owner.place), nil}, depth+1))
	}
	return found
}

// argument returns the argument at a place, and the receiver for -1.
func argument(call *ast.CallExpr, place int) ast.Expr {
	if place < 0 {
		if selector, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr); ok {
			return selector.X
		}
		return nil
	}
	if place >= len(call.Args) || call.Ellipsis.IsValid() {
		return nil
	}
	return call.Args[place]
}

func (p *program) followField(node *ast.SelectorExpr, field *types.Var, given value, depth int) possible {
	if !field.IsField() {
		return p.followVariable(field, given, depth)
	}
	found := possible{sure: true}
	owners := p.follow(value{node.X, given.scope}, depth+1)
	for _, owner := range owners.values {
		if literal, ok := owner.expr.(*ast.CompositeLit); ok {
			if part := p.fieldOf(literal, field.Name()); part != nil {
				found.add(p.follow(value{part, owner.scope}, depth+1))
			}
		}
	}
	if len(found.values) > 0 && !owners.open && len(p.setLater(node.X, field.Name())) == 0 {
		found.sure = found.sure && owners.sure
		return found
	}
	return p.followVariable(field, value{node, nil}, depth)
}

// fieldOf returns what a struct literal gives to a field, and nil when it says
// nothing about it. It also looks into embedded structs.
func (p *program) fieldOf(literal *ast.CompositeLit, name string) ast.Expr {
	structure, ok := typeOf(p, literal).(*types.Struct)
	if !ok {
		return nil
	}
	for place, element := range literal.Elts {
		key, part := "", element
		if pair, ok := element.(*ast.KeyValueExpr); ok {
			if ident, ok := pair.Key.(*ast.Ident); ok {
				key = ident.Name
			}
			part = pair.Value
		} else if place < structure.NumFields() {
			key = structure.Field(place).Name()
		}
		if key == name {
			return part
		}
		if inner, ok := ast.Unparen(part).(*ast.CompositeLit); ok && isEmbedded(structure, key) {
			if found := p.fieldOf(inner, name); found != nil {
				return found
			}
		}
	}
	return nil
}

func isEmbedded(structure *types.Struct, name string) bool {
	for field := range structure.Fields() {
		if field.Name() == name {
			return field.Embedded()
		}
	}
	return false
}

// setLater returns what "next.RunAtMS = x" gives to a field of a variable.
func (p *program) setLater(node ast.Expr, name string) []ast.Expr {
	object := p.variable(node)
	if object == nil {
		return nil
	}
	return p.index.set[object][name]
}

// oneOf is one entry of a table, and nobody knows which.
func (p *program) oneOf(table value, which part, depth int) possible {
	found := p.elements(table, which, depth)
	found.sure = found.sure && len(found.values) == 1
	return found
}

// elements finds the keys or the values of a table that is written out.
func (p *program) elements(table value, which part, depth int) possible {
	tables := p.follow(table, depth+1)
	found := possible{sure: true, open: tables.open}
	for _, each := range tables.values {
		literal, ok := each.expr.(*ast.CompositeLit)
		if !ok {
			return unknown()
		}
		for _, element := range literal.Elts {
			pair, isPair := element.(*ast.KeyValueExpr)
			switch {
			case which == rangeKey && isPair:
				found.add(p.follow(value{pair.Key, each.scope}, depth+1))
			case which == rangeKey:
				return unknown()
			case isPair:
				found.add(p.follow(value{pair.Value, each.scope}, depth+1))
			default:
				found.add(p.follow(value{element, each.scope}, depth+1))
			}
		}
	}
	return found
}

func (p *program) followCall(call *ast.CallExpr, given value, depth int) possible {
	itself := possible{values: []value{given}, sure: true}
	if p.info.Types[call.Fun].IsType() && len(call.Args) == 1 {
		return p.follow(value{call.Args[0], given.scope}, depth+1)
	}
	made := p.callee(call, given.scope, depth)
	if made == nil {
		return itself
	}
	found := possible{sure: true}
	for _, answer := range returned(*made) {
		if len(answer.Results) == 0 {
			return itself
		}
		found.add(p.follow(value{answer.Results[0], made.scope}, depth+1))
	}
	if len(found.values) == 0 {
		return itself
	}
	return found
}

// returned lists the return statements of a function, without those of the
// functions that are made in it.
func returned(of function) []*ast.ReturnStmt {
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

// names are the texts that an expression may be.
type names struct {
	texts []string
	// sure is false when it may be something else as well.
	sure bool
}

// texts returns nil when an expression cannot be read.
func (p *program) texts(given value) *names {
	if given.expr == nil {
		return nil
	}
	if text, ok := p.constant(given.expr); ok {
		return &names{[]string{text}, true}
	}
	if sum, ok := ast.Unparen(given.expr).(*ast.BinaryExpr); ok && sum.Op == token.ADD {
		return joined(p.texts(value{sum.X, given.scope}), p.texts(value{sum.Y, given.scope}))
	}
	found := p.values(given)
	if found.open || len(found.values) == 0 {
		return nil
	}
	all := &names{sure: found.sure}
	for _, each := range found.values {
		text, ok := p.constant(each.expr)
		if !ok {
			sum, isSum := each.expr.(*ast.BinaryExpr)
			if !isSum || each.expr == given.expr {
				return nil
			}
			parts := p.texts(value{sum, each.scope})
			if parts == nil {
				return nil
			}
			all.texts = append(all.texts, parts.texts...)
			continue
		}
		if !slices.Contains(all.texts, text) {
			all.texts = append(all.texts, text)
		}
	}
	return all
}

func joined(first, second *names) *names {
	if first == nil || second == nil || len(first.texts)*len(second.texts) > maxValues {
		return nil
	}
	all := &names{sure: first.sure && second.sure}
	for _, begin := range first.texts {
		for _, end := range second.texts {
			all.texts = append(all.texts, begin+end)
		}
	}
	return all
}

func (p *program) constant(node ast.Expr) (string, bool) {
	known := p.info.Types[node]
	if known.Value == nil || known.Value.Kind() != constant.String {
		return "", false
	}
	return constant.StringVal(known.Value), true
}

// list returns the texts of a slice that is written out.
func (p *program) list(given value) *names {
	found := p.elements(given, rangeValue, 0)
	if found.open || given.expr == nil {
		return nil
	}
	all := &names{sure: found.sure}
	for _, each := range found.values {
		part := p.texts(each)
		if part == nil {
			return nil
		}
		all.texts = append(all.texts, part.texts...)
	}
	return all
}

// setting is what an options struct says about one of its fields.
type setting struct {
	values []value
	// open is true when it may say something that cannot be read.
	open bool
}

func (s setting) empty() bool { return len(s.values) == 0 && !s.open }

// setting reads one field of an options struct: from its literal, and from what
// is set later on the variable that holds it.
func (p *program) setting(options value, name string) setting {
	found := p.values(options)
	answer := setting{open: found.open}
	for _, each := range found.values {
		literal, ok := each.expr.(*ast.CompositeLit)
		if !ok {
			answer.open = answer.open || p.variable(each.expr) == nil || !p.isDeclaredOnly(each.expr)
			continue
		}
		if part := p.fieldOf(literal, name); part != nil {
			answer.values = append(answer.values, value{part, each.scope})
		}
	}
	for node := options.expr; node != nil; {
		for _, later := range p.setLater(node, name) {
			answer.values = append(answer.values, value{later, options.scope})
		}
		node = p.through(node)
	}
	return answer
}

// entry reads one entry of a map that is written out. One that has a name may be
// filled later.
func (p *program) entry(table value, name string) setting {
	found := p.values(table)
	answer := setting{open: found.open || p.variable(table.expr) != nil}
	for _, each := range found.values {
		literal, ok := each.expr.(*ast.CompositeLit)
		if !ok {
			answer.open = true
			continue
		}
		for _, element := range literal.Elts {
			pair, ok := element.(*ast.KeyValueExpr)
			if !ok {
				continue
			}
			key, isConstant := p.constant(pair.Key)
			if key == name {
				answer.values = append(answer.values, value{pair.Value, each.scope})
			}
			answer.open = answer.open || !isConstant
		}
	}
	return answer
}

// isDeclaredOnly is true for "var options CreateOptions", which begins empty.
func (p *program) isDeclaredOnly(node ast.Expr) bool {
	object := p.variable(node)
	_, isParameter := p.index.owners[object]
	return object != nil && !object.IsField() && !isParameter && len(p.index.assigned[object]) == 0
}

// through returns the next expression that a variable or a "&" leads to.
func (p *program) through(node ast.Expr) ast.Expr {
	switch node := ast.Unparen(node).(type) {
	case *ast.UnaryExpr:
		return node.X
	case *ast.Ident:
		if object := p.variable(node); object != nil {
			if assigned := p.index.assigned[object]; len(assigned) == 1 && assigned[0].part == whole {
				if _, isName := ast.Unparen(assigned[0].from).(*ast.Ident); isName {
					return assigned[0].from
				}
			}
		}
	}
	return nil
}

// text returns the only text that a setting can be, or "".
func (p *program) text(of setting) string {
	if of.open || len(of.values) != 1 {
		return ""
	}
	if found := p.texts(of.values[0]); found != nil && len(found.texts) == 1 {
		return found.texts[0]
	}
	return ""
}
