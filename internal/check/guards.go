package check

import (
	"go/ast"
	"go/token"
	"go/types"
	"regexp"
	"slices"
)

// A handler that runs again is safe when it saved a key together with its change
// and looks at that key first. This file finds such code, so that it is not told
// to do what it does already.

// runsSQL holds the methods of database packages that take a statement.
var runsSQL = map[string]bool{
	"Exec": true, "ExecContext": true, "Get": true, "GetContext": true, "MustExec": true,
	"MustExecContext": true, "NamedExec": true, "NamedExecContext": true, "NamedQuery": true,
	"NamedQueryContext": true, "Prepare": true, "PrepareContext": true, "Query": true, "QueryContext": true,
	"QueryRow": true, "QueryRowContext": true, "QueryRowx": true, "QueryRowxContext": true, "Queryx": true,
	"QueryxContext": true, "Queue": true, "Raw": true, "Select": true, "SelectContext": true,
}

// aboutARow finds a look at the error that a second row gives, or no row.
var aboutARow = regexp.MustCompile(`(?i)already.?exists|constraint|duplicate|no.?rows|unique|23505|1062`)

// event is a statement about a table. call runs it, or leads to it.
type event struct {
	does  string // "saves" a key, "inserts" a row or "looks"
	table string
	call  *ast.CallExpr
}

// condition decides what runs after it, or in it.
type condition struct {
	node  ast.Stmt
	tests []ast.Expr
	sides [][]ast.Stmt
}

type guards struct {
	*program
	events     map[ast.Node][]event
	conditions map[ast.Node][]condition
	once       map[onceKey]bool
	statements map[*ast.CallExpr][]statement
}

type onceKey struct {
	node    ast.Node
	inserts string
}

func newGuards(p *program) *guards {
	return &guards{p, map[ast.Node][]event{}, map[ast.Node][]condition{}, map[onceKey]bool{}, map[*ast.CallExpr][]statement{}}
}

// way is the way to a place, for a function that was reached like before.
func (g *guards) way(node, root ast.Node, before way) way {
	return way{
		inStep:   before.inStep,
		inLoop:   before.inLoop || g.isInALoop(node, root),
		once:     before.once || g.isOnce(node, root, ""),
		byEffect: before.byEffect || g.keepsANote(root),
	}
}

func (g *guards) isInALoop(node, root ast.Node) bool {
	parents := g.fileOf(node).parents
	for inside := node; inside != nil && inside != root; inside = parents[inside] {
		switch loop := parents[inside].(type) {
		case *ast.ForStmt:
			if inside == ast.Node(loop.Body) {
				return true
			}
		case *ast.RangeStmt:
			if inside == ast.Node(loop.Body) {
				return true
			}
		}
	}
	return false
}

// keepsANote is true for a function that reserves an effect and looks at what
// the server decided.
func (g *guards) keepsANote(root ast.Node) bool {
	reserves, looks := false, false
	ast.Inspect(root, func(node ast.Node) bool {
		if selector, ok := node.(*ast.SelectorExpr); ok {
			reserves = reserves || selector.Sel.Name == "EffectReserve"
			looks = looks || selector.Sel.Name == "Decision"
		}
		return true
	})
	return reserves && looks
}

// sqlOf reads the statements that a call runs, when their text is in the code.
func (g *guards) sqlOf(call *ast.CallExpr, around *scope) []statement {
	if found, ok := g.statements[call]; ok {
		return found
	}
	var found []statement
	if selector, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr); ok && runsSQL[selector.Sel.Name] {
		for _, argument := range call.Args {
			of, ok := g.info.TypeOf(argument).(*types.Basic)
			if !ok || of.Info()&types.IsString == 0 {
				continue
			}
			if texts := g.texts(value{argument, around}); texts != nil {
				for _, text := range texts.texts {
					found = append(found, statementsIn(text)...)
				}
			}
			break
		}
	}
	g.statements[call] = found
	return found
}

// isOnce is true when a place is reached only when a key is new, or a row is not
// there yet. inserts is the table that the call at this place adds a row to.
func (g *guards) isOnce(node, root ast.Node, inserts string) bool {
	key := onceKey{node, inserts}
	if found, ok := g.once[key]; ok {
		return found
	}
	events := g.eventsIn(root, 0)
	added := map[string]bool{inserts: inserts != ""}
	for _, each := range events {
		if each.does != "looks" {
			added[each.table] = true
		}
	}
	found := slices.ContainsFunc(events, func(each event) bool {
		if ast.Node(each.call) == node {
			// Whoever looks for the error of a second row expects it.
			return each.does == "inserts" && inserts != "" && len(g.about(root, each)) > 0
		}
		if each.does == "looks" && !added[each.table] {
			return false
		}
		return slices.ContainsFunc(g.about(root, each), func(one condition) bool { return g.dependsOn(node, one) })
	})
	g.once[key] = found
	return found
}

// eventsIn tells what a function does with tables, also through others.
func (g *guards) eventsIn(root ast.Node, depth int) []event {
	if found, ok := g.events[root]; ok {
		return found
	}
	g.events[root] = nil // The answer while it is looked for: it may call itself.
	var found []event
	add := func(one event) {
		if !slices.Contains(found, one) {
			found = append(found, one)
		}
	}
	ast.Inspect(root, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		for _, each := range g.sqlOf(call, nil) {
			switch {
			case each.verb == "select":
				add(event{"looks", each.table, call})
			case each.verb == "insert" && each.savesAKey:
				add(event{"saves", each.table, call})
			case each.verb == "insert":
				add(event{"inserts", each.table, call})
			}
		}
		if declared := g.called(call); declared != nil && depth < maxCalls && g.functions[declared] != nil {
			for _, inner := range g.eventsIn(g.functions[declared], depth+1) {
				add(event{inner.does, inner.table, call})
			}
		}
		return true
	})
	g.events[root] = found
	return found
}

// about returns the conditions on what a statement answered, or on something
// that is made of it.
func (g *guards) about(root ast.Node, of event) []condition {
	answers, mistakes := map[types.Object]bool{}, map[types.Object]bool{}
	speaks := func(node ast.Node) (bool, bool) {
		answer, mistake := false, false
		ast.Inspect(node, func(part ast.Node) bool {
			if call, ok := part.(*ast.CallExpr); ok && call == of.call {
				answer = true
			}
			if name, ok := part.(*ast.Ident); ok {
				object := g.info.Uses[name]
				answer = answer || answers[object]
				mistake = mistake || mistakes[object]
			}
			return true
		})
		return answer, mistake
	}
	learn := func(target ast.Expr) bool {
		object := g.variable(target)
		if object == nil || answers[object] || mistakes[object] {
			return false
		}
		if isError(object.Type()) {
			mistakes[object] = true
		} else {
			answers[object] = true
		}
		return true
	}
	for again := true; again; {
		again = false
		ast.Inspect(root, func(node ast.Node) bool {
			switch node := node.(type) {
			case *ast.AssignStmt:
				for _, from := range node.Rhs {
					if answer, _ := speaks(from); answer {
						for _, target := range node.Lhs {
							again = learn(target) || again
						}
					}
				}
			case *ast.CallExpr:
				// "row.Scan(&count)" writes the answer into count.
				if answer, _ := speaks(node.Fun); answer {
					for _, argument := range node.Args {
						if address, ok := argument.(*ast.UnaryExpr); ok && address.Op == token.AND {
							again = learn(address.X) || again
						}
					}
				}
			}
			return true
		})
	}
	return slices.DeleteFunc(slices.Clone(g.conditionsIn(root)), func(one condition) bool {
		return !slices.ContainsFunc(one.tests, func(test ast.Expr) bool {
			answer, mistake := speaks(test)
			if of.does == "inserts" {
				answer = false // Without a conflict clause only its error says that the row was there.
			}
			return answer || mistake && aboutARow.MatchString(g.code(test))
		})
	})
}

func (g *guards) conditionsIn(root ast.Node) []condition {
	if found, ok := g.conditions[root]; ok {
		return found
	}
	var found []condition
	ast.Inspect(root, func(node ast.Node) bool {
		switch node := node.(type) {
		case *ast.IfStmt:
			one := condition{node, []ast.Expr{node.Cond}, [][]ast.Stmt{node.Body.List}}
			switch other := node.Else.(type) {
			case *ast.BlockStmt:
				one.sides = append(one.sides, other.List)
			case *ast.IfStmt:
				one.sides = append(one.sides, []ast.Stmt{other})
			}
			found = append(found, one)
		case *ast.SwitchStmt:
			one := condition{node: node}
			if node.Tag != nil {
				one.tests = append(one.tests, node.Tag)
			}
			for _, each := range node.Body.List {
				if clause, ok := each.(*ast.CaseClause); ok {
					one.tests = append(one.tests, clause.List...)
					one.sides = append(one.sides, clause.Body)
				}
			}
			found = append(found, one)
		}
		return true
	})
	g.conditions[root] = found
	return found
}

// dependsOn is true when a place is on one side of a condition, or after one
// that leaves.
func (g *guards) dependsOn(node ast.Node, on condition) bool {
	leaves := false
	for _, side := range on.sides {
		if len(side) == 0 {
			continue
		}
		if side[0].Pos() <= node.Pos() && node.End() <= side[len(side)-1].End() {
			return true
		}
		leaves = leaves || isLeaving(side[len(side)-1])
	}
	if !leaves || on.node.End() > node.Pos() {
		return false
	}
	// "if err != nil { if isDuplicate(err) { return done }; return err }" leaves as a whole.
	parents := g.fileOf(on.node).parents
	for around := parents[ast.Node(on.node)]; around != nil; around = parents[around] {
		if around.Pos() <= node.Pos() && node.End() <= around.End() {
			_, isBlock := around.(*ast.BlockStmt)
			_, isCase := around.(*ast.CaseClause)
			return isBlock || isCase
		}
		if outer, ok := around.(*ast.IfStmt); ok {
			if count := len(outer.Body.List); count == 0 || !isLeaving(outer.Body.List[count-1]) {
				return false
			}
		}
	}
	return false
}

func isLeaving(node ast.Stmt) bool {
	switch node := node.(type) {
	case *ast.ReturnStmt, *ast.BranchStmt:
		return true
	case *ast.ExprStmt:
		call, ok := node.X.(*ast.CallExpr)
		if !ok {
			return false
		}
		name, ok := call.Fun.(*ast.Ident)
		return ok && name.Name == "panic"
	}
	return false
}
