package check

import (
	"go/ast"
	"go/token"
	"go/types"
	"regexp"
	"slices"
)

// mistake says whether a function returns an error on a way.
type mistake int

const (
	perhaps mistake = iota
	never
	surely
)

// lastError says where the Flow is when a variable holds an error, and where when it
// holds nil. A nil list means that this is not so any more.
type lastError struct {
	object    types.Object
	good, bad []string
}

func (f *lastError) equal(g *lastError) bool {
	if f == nil || g == nil {
		return f == g
	}
	return f.object == g.object && slices.Equal(f.good, g.good) && slices.Equal(f.bad, g.bad) &&
		(f.good == nil) == (g.good == nil) && (f.bad == nil) == (g.bad == nil)
}

// after returns the point after a call whose error is in a variable.
func (p *point) after(object types.Object, good, bad *point) *point {
	found := &lastError{object: object}
	if good != nil {
		found.good = good.states
	}
	if bad != nil {
		found.bad = bad.states
	}
	return &point{p.states, p.held, found}
}

// when returns the point where a variable is known to hold an error, or nil.
func (p *point) when(object types.Object, isError bool) *point {
	states := p.states
	if p.last != nil && p.last.object == object {
		side := p.last.good
		if isError {
			side = p.last.bad
		}
		if side != nil {
			states = side
		}
	}
	found := &lastError{object: object}
	if isError {
		found.bad = states
	} else {
		found.good = states
	}
	return &point{states, p.held, found}
}

// condition follows a condition, and tells where the code can be when it is true
// and when it is not.
func (r *reader) condition(node ast.Expr, here *point, frame *frame) (yes, no *point) {
	if here == nil {
		return nil, nil
	}
	switch part := ast.Unparen(node).(type) {
	case *ast.UnaryExpr:
		if part.Op == token.NOT {
			no, yes = r.condition(part.X, here, frame)
			return yes, no
		}
	case *ast.BinaryExpr:
		switch part.Op {
		case token.LAND:
			first, not := r.condition(part.X, here, frame)
			both, other := r.condition(part.Y, first, frame)
			return both, join(not, other)
		case token.LOR:
			first, not := r.condition(part.X, here, frame)
			second, neither := r.condition(part.Y, not, frame)
			return join(first, second), neither
		case token.EQL, token.NEQ:
			value := part.X
			if isNil(r.info, value) {
				value = part.Y
			} else if !isNil(r.info, part.Y) {
				break
			}
			isNot, is := r.whenNil(value, here, frame)
			if part.Op == token.EQL {
				return is, isNot
			}
			return isNot, is
		}
	case *ast.CallExpr:
		if called := r.called(part); called != nil && len(part.Args) == 2 &&
			(called.FullName() == "errors.Is" || called.FullName() == "errors.As") {
			if object := r.variable(part.Args[0]); object != nil {
				return here.when(object, true), here
			}
		}
	}
	after, _ := r.value(node, here, frame)
	return after, after
}

// whenNil tells where the code can be when a value is not nil, and when it is.
func (r *reader) whenNil(node ast.Expr, here *point, frame *frame) (isNot, is *point) {
	name, ok := ast.Unparen(node).(*ast.Ident)
	if !ok {
		after, _ := r.value(node, here, frame)
		return after, after
	}
	object := r.variable(name)
	if object == nil {
		return here, here
	}
	if isError(object.Type()) {
		return here.when(object, true), here.when(object, false)
	}
	outcomes, isHeld := here.held[object]
	if !isHeld {
		return here, here
	}
	return here.with(object, withoutNothing(outcomes)),
		here.with(object, slices.DeleteFunc(slices.Clone(outcomes), func(each *outcome) bool { return each.kind != nothing }))
}

// answers tells what a return gives back, or what a deferred function makes of it.
func (r *reader) answers(node *ast.ReturnStmt, here *point, frame *frame) []result {
	ends := r.returned(node, here, frame)
	if len(frame.deferred) == 0 || len(ends) == 0 {
		return ends
	}
	return append(slices.Clone(ends), result{here, frame.deferred, never})
}

func (r *reader) returned(node *ast.ReturnStmt, here *point, frame *frame) []result {
	if len(node.Results) == 0 {
		end := result{point: here}
		for _, object := range r.named(frame.kind) {
			if outcomeType(object.Type()) {
				end.outcomes = here.held[object]
			}
			if here.last != nil && here.last.object == object {
				return r.withMistake(end, object, node)
			}
		}
		return []result{end}
	}
	count := r.countResults(frame.kind)
	if len(node.Results) < count {
		return r.ways(node.Results[0], here, frame) // The answer of one call.
	}
	ends := []result{{point: here}}
	chosen := -1
	for place := range node.Results {
		if outcomeType(r.resultType(frame.kind, place)) {
			chosen = place
		}
	}
	if chosen >= 0 {
		ends = r.ways(node.Results[chosen], here, frame)
	}
	last := node.Results[count-1]
	givesAnError := isError(r.resultType(frame.kind, count-1))
	for place, each := range node.Results {
		if place == chosen {
			continue
		}
		var found []result
		for _, end := range ends {
			if after, _ := r.value(each, end.point, frame); after != nil {
				end.point = after
				found = append(found, end)
			}
		}
		ends = found
	}
	var all []result
	for _, end := range ends {
		if chosen >= 0 && (count > 2 || count == 2 && !givesAnError) {
			// "return nil, false" says by itself that there is no outcome.
			end.outcomes = withoutNothing(end.outcomes)
		}
		switch {
		case !givesAnError:
			all = append(all, end)
		case isNil(r.info, last):
			end.mistake = never
			all = append(all, end)
		case chosen < 0 && count == 1 && end.mistake != perhaps:
			all = append(all, end)
		default:
			all = append(all, r.withMistake(end, r.variable(last), node)...)
			if r.isAnError(last) {
				all[len(all)-1].mistake = surely
			}
		}
	}
	return all
}

// withMistake splits a way to return into the one with an error and the one
// without, as far as that is known.
func (r *reader) withMistake(end result, object types.Object, node *ast.ReturnStmt) []result {
	wrong := []*outcome{r.outcome(outcome{kind: mistaken, node: node})}
	if known := end.point.last; known != nil && known.object == object && object != nil {
		var ends []result
		if known.good != nil {
			ends = append(ends, result{end.point.moved(known.good), end.outcomes, never})
		}
		if known.bad != nil {
			ends = append(ends, result{end.point.moved(known.bad), wrong, surely})
		}
		return ends
	}
	for _, each := range end.outcomes {
		if each.kind != nothing { // A nil is right with an error.
			wrong = append(wrong, each)
		}
	}
	return []result{{end.point, wrong, perhaps}}
}

var makesAnError = regexp.MustCompile(`^(errors\.New|fmt\.Errorf)$`)

// isAnError is true for an expression that is an error and never nil.
func (r *reader) isAnError(node ast.Expr) bool {
	switch node := ast.Unparen(node).(type) {
	case *ast.CallExpr:
		called := r.called(node)
		return called != nil && makesAnError.MatchString(called.FullName())
	case *ast.CompositeLit:
		return true
	case *ast.UnaryExpr:
		return node.Op == token.AND
	case *ast.Ident, *ast.SelectorExpr:
		object := r.variable(node)
		return object != nil && object.Pkg() != nil && object.Parent() == object.Pkg().Scope()
	}
	return false
}

func (r *reader) countResults(kind *ast.FuncType) int {
	if kind.Results == nil {
		return 0
	}
	return kind.Results.NumFields()
}

func (r *reader) resultType(kind *ast.FuncType, place int) types.Type {
	if kind.Results == nil {
		return nil
	}
	for _, field := range kind.Results.List {
		count := max(len(field.Names), 1)
		if place < count {
			return r.info.TypeOf(field.Type)
		}
		place -= count
	}
	return nil
}

func isError(of types.Type) bool {
	return of != nil && types.Identical(of, types.Universe.Lookup("error").Type())
}

func isNil(info *types.Info, node ast.Expr) bool { return info.Types[node].IsNil() }
