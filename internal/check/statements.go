package check

import (
	"go/ast"
	"go/token"
	"go/types"
	"slices"
)

func (r *reader) block(statements []ast.Stmt, here *point, frame *frame) *point {
	for place, statement := range statements {
		if labeled, ok := statement.(*ast.LabeledStmt); ok {
			return r.labeled(labeled, statements[place+1:], here, frame)
		}
		if here != nil {
			here = r.statement(statement, here, frame, "")
		}
	}
	return here
}

// labeled follows a line with a label and those after it, once more as long as a
// goto comes back with something new.
func (r *reader) labeled(node *ast.LabeledStmt, rest []ast.Stmt, here *point, frame *frame) *point {
	for {
		here = join(here, frame.gotos[node.Label.Name])
		end := here
		if here != nil {
			end = r.statement(node, here, frame, "")
		}
		end = r.block(rest, end, frame)
		if again := join(here, frame.gotos[node.Label.Name]); again == nil || here != nil && again.equal(here) {
			return end
		}
	}
}

func (r *reader) statement(node ast.Stmt, here *point, frame *frame, label string) *point {
	switch node := node.(type) {
	case *ast.ReturnStmt:
		frame.returns = append(frame.returns, r.answers(node, here, frame)...)
		return nil
	case *ast.ExprStmt:
		return r.unused(node.X, here, frame)
	case *ast.AssignStmt:
		return r.assign(node, here, frame)
	case *ast.DeclStmt:
		return r.declare(node, here, frame)
	case *ast.BlockStmt:
		return r.block(node.List, here, frame)
	case *ast.LabeledStmt:
		return r.statement(node.Stmt, here, frame, node.Label.Name)
	case *ast.IfStmt:
		if node.Init != nil {
			here = r.statement(node.Init, here, frame, "")
		}
		yes, no := r.condition(node.Cond, here, frame)
		if node.Else != nil && no != nil {
			no = r.statement(node.Else, no, frame, "")
		}
		return join(r.block(node.Body.List, yes, frame), no)
	case *ast.ForStmt:
		if node.Init != nil {
			here = r.statement(node.Init, here, frame, "")
		}
		return r.loop(node.Cond, node.Post, node.Body, node.Cond != nil, here, frame, label)
	case *ast.RangeStmt:
		here, _ = r.value(node.X, here, frame)
		return r.loop(nil, nil, node.Body, true, here, frame, label)
	case *ast.SwitchStmt:
		if node.Init != nil {
			here = r.statement(node.Init, here, frame, "")
		}
		if node.Tag != nil {
			here, _ = r.value(node.Tag, here, frame)
		}
		return r.cases(node.Body, node.Tag == nil, here, frame, label)
	case *ast.TypeSwitchStmt:
		if node.Init != nil {
			here = r.statement(node.Init, here, frame, "")
		}
		return r.cases(node.Body, false, r.statement(node.Assign, here, frame, ""), frame, label)
	case *ast.SelectStmt:
		return r.cases(node.Body, false, here, frame, label)
	case *ast.BranchStmt:
		r.jump(node, here, frame)
		return nil
	case *ast.DeferStmt:
		return r.deferred(node.Call, here, frame)
	case *ast.GoStmt:
		return r.later(node.Call, here, frame)
	}
	return r.parts(node, here, frame)
}

// later follows a call whose answer nobody gets.
func (r *reader) later(call *ast.CallExpr, here *point, frame *frame) *point {
	if end, _ := r.value(call, here, frame); end != nil {
		return end
	}
	return here
}

// deferred follows a call that runs when the function returns. It may put an
// outcome into a result that has a name.
func (r *reader) deferred(call *ast.CallExpr, here *point, frame *frame) *point {
	clean := here
	var results []types.Object
	for _, object := range r.named(frame.kind) {
		if outcomeType(object.Type()) {
			results, clean = append(results, object), clean.with(object, nil)
		}
	}
	end := r.later(call, clean, frame)
	for _, object := range results {
		frame.deferred = union(frame.deferred, end.held[object])
		end = end.with(object, here.held[object])
	}
	return end
}

func (r *reader) declare(node *ast.DeclStmt, here *point, frame *frame) *point {
	declaration, ok := node.Decl.(*ast.GenDecl)
	if !ok {
		return here
	}
	for _, each := range declaration.Specs {
		given, ok := each.(*ast.ValueSpec)
		if !ok {
			continue
		}
		targets := make([]ast.Expr, len(given.Names))
		for place, name := range given.Names {
			targets[place] = name
		}
		if len(given.Values) > 0 {
			here = r.give(targets, given.Values, here, frame)
			continue
		}
		for _, name := range given.Names {
			if object := r.info.Defs[name]; object != nil && outcomeType(object.Type()) {
				here = here.with(object, []*outcome{r.zero(name, object)})
			}
		}
	}
	return here
}

// zero is what "var next ferricstore.TransitionResult" holds before it is set.
func (r *reader) zero(name *ast.Ident, object types.Object) *outcome {
	if kind := kindOfStruct[sdkType(object.Type())]; kind != "" && !isPointer(object.Type()) {
		return r.fromOptions(kind, name, value{name, nil})
	}
	return r.outcome(outcome{kind: nothing, node: name})
}

func isPointer(of types.Type) bool {
	_, ok := of.Underlying().(*types.Pointer)
	return ok
}

func (r *reader) assign(node *ast.AssignStmt, here *point, frame *frame) *point {
	for _, target := range node.Lhs {
		if _, isName := target.(*ast.Ident); !isName {
			here = r.parts(target, here, frame)
		}
	}
	return r.give(node.Lhs, node.Rhs, here, frame)
}

func (r *reader) give(targets, values []ast.Expr, here *point, frame *frame) *point {
	isPair := len(values) == len(targets)
	for place, from := range values {
		before := here
		var good, bad *point
		var outcomes []*outcome
		for _, way := range r.ways(from, here, frame) {
			if way.mistake != surely {
				good = join(good, way.point)
			}
			if way.mistake != never {
				bad = join(bad, way.point)
			}
			outcomes = union(outcomes, way.outcomes)
		}
		if here = join(good, bad); here == nil {
			return nil
		}
		// An outcome that comes with an error is looked at only when there is none.
		outcomes = slices.DeleteFunc(slices.Clone(outcomes), func(o *outcome) bool { return o.kind == mistaken })
		for number, target := range targets {
			name, ok := target.(*ast.Ident)
			if !ok || isPair && number != place {
				continue
			}
			object, of := r.info.ObjectOf(name), r.typeAt(from, number, isPair)
			switch {
			case outcomeType(of) && name.Name == "_":
				r.drop(from, outcomes, before, frame)
			case object == nil:
			case outcomeType(of):
				here = here.with(object, outcomes)
			case isError(of):
				here = here.after(object, good, bad)
			}
		}
	}
	return here
}

// typeAt is the type of one result of a call, or of the whole expression.
func (r *reader) typeAt(node ast.Expr, number int, isWhole bool) types.Type {
	of := r.info.TypeOf(node)
	if several, ok := of.(*types.Tuple); ok && !isWhole {
		if number < several.Len() {
			return several.At(number).Type()
		}
		return nil
	}
	if number > 0 && !isWhole {
		return nil
	}
	return of
}

func (r *reader) loop(
	condition ast.Expr, after ast.Stmt, body *ast.BlockStmt, ends bool, here *point, frame *frame, label string,
) *point {
	if here == nil {
		return nil
	}
	for {
		around := &jump{label: label, isLoop: true}
		frame.jumps = append(frame.jumps, around)
		begin, finished := here, here
		if condition != nil {
			begin, finished = r.condition(condition, here, frame)
		}
		end := r.block(body.List, begin, frame)
		end = join(append(around.continues, end)...)
		frame.jumps = frame.jumps[:len(frame.jumps)-1]
		if end != nil && after != nil {
			end = r.statement(after, end, frame, "")
		}
		again := join(here, end)
		if again.equal(here) {
			if !ends {
				finished = nil
			}
			return join(append(around.breaks, finished)...)
		}
		here = again
	}
}

// cases follows the parts of a switch or a select. isChoice is true for a switch
// whose cases are conditions.
func (r *reader) cases(body *ast.BlockStmt, isChoice bool, here *point, frame *frame, label string) *point {
	if here == nil {
		return nil
	}
	around := &jump{label: label}
	frame.jumps = append(frame.jumps, around)
	var ends []*point
	var through *point
	rest := r.rest(body, isChoice, here, frame)
	for _, each := range body.List {
		begin := here
		var statements []ast.Stmt
		switch each := each.(type) {
		case *ast.CaseClause:
			if isChoice {
				begin, here = r.choice(each, here, rest, frame)
			} else {
				for _, condition := range each.List {
					begin, _ = r.value(condition, begin, frame)
				}
			}
			statements = each.Body
		case *ast.CommClause:
			if each.Comm != nil {
				begin = r.statement(each.Comm, begin, frame, "")
			}
			statements = each.Body
		}
		begin = join(begin, through)
		through = nil
		if count := len(statements); count > 0 {
			if last, ok := statements[count-1].(*ast.BranchStmt); ok && last.Tok == token.FALLTHROUGH {
				through = r.block(statements[:count-1], begin, frame)
				continue
			}
		}
		ends = append(ends, r.block(statements, begin, frame))
	}
	frame.jumps = frame.jumps[:len(frame.jumps)-1]
	if !slices.ContainsFunc(body.List, takesTheRest) {
		ends = append(ends, here)
	}
	return join(append(ends, around.breaks...)...)
}

// choice returns where the code can be in one case, and after it was left out.
func (r *reader) choice(clause *ast.CaseClause, here, rest *point, frame *frame) (*point, *point) {
	if clause.List == nil {
		return rest, here
	}
	var yes *point
	for _, condition := range clause.List {
		var is *point
		is, here = r.condition(condition, here, frame)
		yes = join(yes, is)
	}
	return yes, here
}

// rest returns where the code can be when no condition of a switch is true.
func (r *reader) rest(body *ast.BlockStmt, isChoice bool, here *point, frame *frame) *point {
	for _, each := range body.List {
		if clause, ok := each.(*ast.CaseClause); ok && isChoice && clause.List != nil {
			_, here = r.choice(clause, here, nil, frame)
		}
	}
	return here
}

// takesTheRest is true for a default, and for a case of a select, which waits
// until one of them can go on.
func takesTheRest(node ast.Stmt) bool {
	each, ok := node.(*ast.CaseClause)
	return !ok || each.List == nil
}

func (r *reader) jump(node *ast.BranchStmt, here *point, frame *frame) {
	if node.Tok == token.GOTO {
		if frame.gotos == nil {
			frame.gotos = map[string]*point{}
		}
		frame.gotos[node.Label.Name] = join(frame.gotos[node.Label.Name], here)
		return
	}
	for _, around := range slices.Backward(frame.jumps) {
		if node.Label != nil && around.label != node.Label.Name {
			continue
		}
		if node.Tok == token.BREAK {
			around.breaks = append(around.breaks, here)
			return
		}
		if node.Tok == token.CONTINUE && around.isLoop {
			around.continues = append(around.continues, here)
			return
		}
	}
}
