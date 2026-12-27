package check

import (
	"go/ast"
	"go/types"
	"regexp"
	"slices"
	"strings"
)

var (
	aKey = regexp.MustCompile(`(?i)idempoten|paypal-request-id`)
	// perhapsAKey holds names that one service takes for a key, and that another
	// only writes to its log.
	perhapsAKey = regexp.MustCompile(`(?i)request.?id|dedup|nonce|client.?token`)
	// changes finds functions that give something else each time.
	changes = regexp.MustCompile(`^(` + strings.Join([]string{
		`github\.com/(google|gofrs|satori|hashicorp)/(go\.|go-)?uuid(/v5)?\.` +
			`(GenerateUUID|New(DCE\w*|Random\w*|String|UUID|V[12467]\w*)?)`,
		`github\.com/(rs/xid|segmentio/ksuid)\.New\w*`,
		`github\.com/oklog/ulid(/v2)?\.(Make|New|MustNew\w*)`,
		`github\.com/matoous/go-nanoid(/v2)?\.\w+`,
		`\(?\*?math/rand(/v2)?\.(Rand\)\.)?\w+`,
		`crypto/rand\.\w+`,
		`time\.Now`,
	}, "|") + `)$`)
	// makesEmpty finds functions that make a request, and reads those that only
	// look at one, or send it.
	makesEmpty = regexp.MustCompile(`^(net/http\.NewRequest(WithContext)?|\(\*\S*/resty(/v\d)?\.Client\)\.(R|NewRequest))$`)
	reads      = regexp.MustCompile(`^(\(\*net/http\.Client\)\.Do|(fmt|log|log/slog|net/http/httputil)\.\w+)$`)
	takesABody = regexp.MustCompile(`^(net/http|\(\*net/http\.Client\))\.(Do|Post)$`)
	wrapsABody = regexp.MustCompile(`^(net/http\.NewRequest(WithContext)?|bytes\.NewBuffer(String)?|(bytes|strings)\.NewReader` +
		`|encoding/json\.Marshal(Indent)?|io\.NopCloser|\(net/url\.Values\)\.Encode)$`)
	fillsBytes = regexp.MustCompile(`^(crypto|math)/rand\.Read$`)
)

// changingFields are parts of a Flow that differ when the same handler runs
// again.
var changingFields = map[string]bool{
	"FencingToken": true, "LeaseToken": true, "Releases": true, "Version": true,
}

// key is a value that a call sends as its idempotency key.
type key struct {
	name  string
	value value
}

// keys finds the idempotency keys of calls.
type keys struct {
	*program
	// uses are the calls that something is done to a variable with, and entries
	// what is put into it by "header[name] = value".
	uses    map[types.Object][]*ast.CallExpr
	entries map[types.Object][]entry
}

type entry struct{ name, value ast.Expr }

func newKeys(p *program) *keys {
	k := &keys{p, map[types.Object][]*ast.CallExpr{}, map[types.Object][]entry{}}
	for _, file := range p.files {
		ast.Inspect(file.tree, func(node ast.Node) bool {
			if given, ok := node.(*ast.AssignStmt); ok && len(given.Lhs) == len(given.Rhs) {
				for place, target := range given.Lhs {
					if table, ok := target.(*ast.IndexExpr); ok {
						if object := p.root(table.X); object != nil {
							k.entries[object] = append(k.entries[object], entry{table.Index, given.Rhs[place]})
						}
					}
				}
			}
			return true
		})
	}
	for _, call := range p.index.calls {
		parts := slices.Clone(call.Args)
		if selector, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr); ok {
			parts = append(parts, selector.X)
		}
		for _, part := range parts {
			if object := p.root(part); object != nil && !slices.Contains(k.uses[object], call) {
				k.uses[object] = append(k.uses[object], call)
			}
		}
	}
	return k
}

// root returns the variable at the begin of "request.Header".
func (p *program) root(node ast.Expr) types.Object {
	for {
		switch part := ast.Unparen(node).(type) {
		case *ast.SelectorExpr:
			node = part.X
		case *ast.UnaryExpr:
			node = part.X
		case *ast.StarExpr:
			node = part.X
		case *ast.IndexExpr:
			node = part.X
		case *ast.CallExpr:
			selector, ok := ast.Unparen(part.Fun).(*ast.SelectorExpr)
			if !ok {
				return nil
			}
			node = selector.X
		case *ast.Ident:
			if object, ok := p.info.ObjectOf(part).(*types.Var); ok {
				return object
			}
			return nil
		default:
			return nil
		}
	}
}

// of finds the keys that a call gets. open is true when it gets something that
// nobody can look into.
func (k *keys) of(call *ast.CallExpr, around *scope) (found []key, open bool) {
	seen := map[types.Object]bool{}
	called := k.called(call)
	sendsABody := called != nil && takesABody.MatchString(called.FullName())
	for _, argument := range call.Args {
		if sendsABody {
			found = append(found, k.inBody(value{argument, around}, 0)...)
		}
		if k.isTable(argument) && (!sendsABody || called.Name() != "Post") {
			more, isOpen := k.in(value{argument, around}, seen, 0)
			found, open = append(found, more...), open || isOpen
		}
	}
	// A builder: "client.R().SetHeader("Idempotency-Key", key).Post(url)".
	for node := argument(call, -1); node != nil; {
		inner, ok := ast.Unparen(node).(*ast.CallExpr)
		if !ok {
			more, isOpen := k.in(value{node, around}, seen, 0)
			found, open = append(found, more...), open || isOpen && k.isBuilder(node)
			break
		}
		more, isOpen := k.named(inner, around, seen, 0)
		found, open = append(found, more...), open || isOpen
		node = argument(inner, -1)
	}
	found = append(found, k.parameters(call, around)...)
	return found, open
}

// inBody finds the keys in what is sent, as far as the code shows that:
// "bytes.NewReader(body)", with "body, err := json.Marshal(charge)".
func (k *keys) inBody(given value, depth int) []key {
	if depth > maxDepth {
		return nil
	}
	var found []key
	for _, each := range k.values(given).values {
		call, ok := each.expr.(*ast.CallExpr)
		if !ok {
			if k.isTable(each.expr) {
				more, _ := k.in(each, map[types.Object]bool{}, depth+1)
				found = append(found, more...)
			}
			continue
		}
		if called := k.called(call); called == nil || !wrapsABody.MatchString(called.FullName()) {
			continue
		}
		for place := -1; place < len(call.Args); place++ {
			if part := argument(call, place); part != nil {
				found = append(found, k.inBody(value{part, each.scope}, depth+1)...)
			}
		}
	}
	return found
}

// isBuilder is true for a request that is put together by its methods.
func (k *keys) isBuilder(node ast.Expr) bool {
	of := k.info.TypeOf(node)
	return of != nil && strings.HasSuffix(of.String(), ".Request")
}

// in finds the keys in a struct, a table or a request.
func (k *keys) in(given value, seen map[types.Object]bool, depth int) (found []key, open bool) {
	if depth > maxDepth || given.expr == nil || k.steps > maxSteps {
		return nil, true
	}
	if object := k.root(given.expr); object != nil && !seen[object] {
		seen[object] = true
		found, open = k.setOn(object, given.scope, seen, depth)
		if bound, ok := given.scope.lookup(object); ok {
			more, isOpen := k.in(bound, seen, depth+1)
			found, open = append(found, more...), open || isOpen
		}
	}
	all := k.values(given)
	open = open || all.open
	for _, each := range all.values {
		switch node := each.expr.(type) {
		case *ast.CompositeLit:
			for _, element := range node.Elts {
				pair, ok := element.(*ast.KeyValueExpr)
				if !ok {
					continue
				}
				name := k.oneText(value{pair.Key, each.scope})
				if ident, ok := pair.Key.(*ast.Ident); ok && name == "" {
					name = ident.Name // The field of a struct, or a constant that is not read.
				}
				open = open || name == ""
				found = append(found, key{name, value{pair.Value, each.scope}})
				if k.isTable(pair.Value) {
					more, isOpen := k.in(value{pair.Value, each.scope}, seen, depth+1)
					found, open = append(found, more...), open || isOpen
				}
			}
		case *ast.CallExpr:
			open = open || !k.isEmpty(node)
			if object := k.holderOf(node); object != nil && !seen[object] {
				seen[object] = true
				more, isOpen := k.setOn(object, each.scope, seen, depth)
				found, open = append(found, more...), open || isOpen
			}
		}
	}
	// "pay(paramsFor(order))": the function may set the key on what it returns.
	if call, ok := ast.Unparen(given.expr).(*ast.CallExpr); ok {
		if made := k.callee(call, given.scope, 0); made != nil {
			for _, answer := range k.returned(*made) {
				if len(answer.Results) > 0 && k.isTable(answer.Results[0]) {
					more, isOpen := k.in(value{answer.Results[0], made.scope}, seen, depth+1)
					found, open = append(found, more...), open || isOpen
				}
			}
		}
	}
	return found, open
}

// isEmpty is true for a call that makes something without a key in it.
func (k *keys) isEmpty(call *ast.CallExpr) bool {
	if name, ok := ast.Unparen(call.Fun).(*ast.Ident); ok {
		if _, ok := k.info.Uses[name].(*types.Builtin); ok {
			return true
		}
	}
	called := k.called(call)
	return called != nil && makesEmpty.MatchString(called.FullName())
}

func (k *keys) isTable(node ast.Expr) bool {
	switch typeOf(k.program, node).(type) {
	case *types.Struct, *types.Map:
		return true
	}
	return false
}

// holderOf returns the variable that gets the answer of a call.
func (k *keys) holderOf(call *ast.CallExpr) types.Object {
	if parent, ok := k.fileOf(call).parents[call].(*ast.AssignStmt); ok {
		if object := k.variable(parent.Lhs[0]); object != nil {
			return object
		}
	}
	return nil
}

// setOn finds the keys that later lines give to a variable.
func (k *keys) setOn(object types.Object, around *scope, seen map[types.Object]bool, depth int) (found []key, open bool) {
	for _, each := range k.entries[object] {
		name := k.oneText(value{each.name, around})
		found, open = append(found, key{name, value{each.value, around}}), open || name == ""
	}
	for name, values := range k.index.set[object] {
		for _, each := range values {
			found = append(found, key{name, value{each, around}})
			if each != nil && k.isTable(each) {
				more, isOpen := k.in(value{each, around}, seen, depth+1)
				found, open = append(found, more...), open || isOpen
			}
		}
	}
	for _, call := range k.uses[object] {
		if argument(call, -1) != nil && k.root(argument(call, -1)) == object {
			more, isOpen := k.named(call, around, seen, depth)
			found, open = append(found, more...), open || isOpen
			continue
		}
		// It is given to another function, which may add a key.
		for place, each := range call.Args {
			if k.root(each) != object || !k.isRequest(each) {
				continue
			}
			made := k.callee(call, around, 0)
			if made == nil {
				open = open || !k.onlyReads(call, around)
				continue
			}
			if inner := parameterAt(k.program, *made, place); inner != nil && !seen[inner] {
				seen[inner] = true
				more, isOpen := k.setOn(inner, made.scope, seen, depth+1)
				found, open = append(found, more...), open || isOpen
			}
		}
	}
	return found, open
}

// isRequest is true for what can be changed by the function that gets it.
func (k *keys) isRequest(node ast.Expr) bool {
	switch k.info.TypeOf(node).Underlying().(type) {
	case *types.Pointer, *types.Map:
		return true
	}
	return false
}

// onlyReads is true for a call that leaves a request as it is.
func (k *keys) onlyReads(call *ast.CallExpr, around *scope) bool {
	called := k.called(call)
	return called != nil && reads.MatchString(called.FullName()) || k.service(call, around) != nil
}

func parameterAt(p *program, of function, place int) types.Object {
	for _, field := range of.kind().Params.List {
		for _, name := range field.Names {
			if place == 0 {
				return p.info.Defs[name]
			}
			place--
		}
	}
	return nil
}

// named reads "header.Set("Idempotency-Key", key)" and "SetIdempotencyKey(key)".
func (k *keys) named(call *ast.CallExpr, around *scope, seen map[types.Object]bool, depth int) (found []key, open bool) {
	selector, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	if !ok {
		return nil, false
	}
	switch len(call.Args) {
	case 1:
		found = append(found, key{selector.Sel.Name, value{call.Args[0], around}})
		if k.isTable(call.Args[0]) {
			more, isOpen := k.in(value{call.Args[0], around}, seen, depth+1)
			found, open = append(found, more...), isOpen
		}
	case 2:
		name := k.oneText(value{call.Args[0], around})
		found, open = append(found, key{name, value{call.Args[1], around}}), name == ""
	}
	return found, open
}

// parameters finds arguments for a parameter such as "idempotencyKey".
func (k *keys) parameters(call *ast.CallExpr, around *scope) []key {
	called := k.called(call)
	if called == nil {
		return nil
	}
	var found []key
	given := called.Signature().Params()
	for place := range min(given.Len(), len(call.Args)) {
		found = append(found, key{given.At(place).Name(), value{call.Args[place], around}})
	}
	return found
}

// mayBeGiven is true when a call gets a key, or something that hides one.
func (k *keys) mayBeGiven(call *ast.CallExpr, around *scope) bool {
	defer k.ask()()
	found, open := k.of(call, around)
	return open || slices.ContainsFunc(found, func(each key) bool {
		return aKey.MatchString(each.name) || perhapsAKey.MatchString(each.name)
	})
}

// whatChanges returns the part of the key of a call that is another one in the
// next run, such as "uuid.NewString()".
func (k *keys) whatChanges(call *ast.CallExpr, around *scope) ast.Expr {
	defer k.ask()()
	found, _ := k.of(call, around)
	for _, each := range found {
		if aKey.MatchString(each.name) {
			if part := k.changingPart(each.value, map[ast.Expr]bool{}, 0); part != nil {
				return part
			}
		}
	}
	return nil
}

func (k *keys) changingPart(given value, seen map[ast.Expr]bool, depth int) ast.Expr {
	if given.expr == nil || seen[given.expr] || depth > maxDepth {
		return nil
	}
	seen[given.expr] = true
	inside := func(parts ...ast.Expr) ast.Expr {
		for _, part := range parts {
			if found := k.changingPart(value{part, given.scope}, seen, depth+1); found != nil {
				return found
			}
		}
		return nil
	}
	switch node := given.expr.(type) {
	case *ast.CallExpr:
		return k.changingCall(node, given, seen, depth, inside)
	case *ast.SelectorExpr:
		if owner := sdkType(k.info.TypeOf(k.first(node))); owner == "WorkflowContext" || owner == "FlowRecord" {
			if changingFields[node.Sel.Name] {
				return node
			}
			return nil
		}
		if object := k.variable(node); object == nil || !object.IsField() {
			return nil
		}
		for _, each := range k.values(given).values {
			if each.expr != given.expr {
				if found := k.changingPart(each, seen, depth+1); found != nil {
					return found
				}
			}
		}
		return nil
	case *ast.Ident:
		return k.changingVariable(node, given, seen, depth)
	case *ast.ParenExpr:
		return inside(node.X)
	case *ast.UnaryExpr:
		return inside(node.X)
	case *ast.StarExpr:
		return inside(node.X)
	case *ast.TypeAssertExpr:
		return inside(node.X)
	case *ast.SliceExpr:
		return inside(node.X)
	case *ast.IndexExpr:
		return inside(node.X, node.Index)
	case *ast.BinaryExpr:
		return inside(node.X, node.Y)
	case *ast.CompositeLit:
		return inside(node.Elts...)
	case *ast.KeyValueExpr:
		return inside(node.Value)
	}
	return nil
}

// first returns the expression at the begin of a chain.
func (k *keys) first(node ast.Expr) ast.Expr {
	for {
		selector, ok := ast.Unparen(node).(*ast.SelectorExpr)
		if !ok {
			return node
		}
		node = selector.X
	}
}

func (k *keys) changingCall(
	call *ast.CallExpr, given value, seen map[ast.Expr]bool, depth int, inside func(...ast.Expr) ast.Expr,
) ast.Expr {
	called := k.called(call)
	if called != nil && changes.MatchString(called.FullName()) {
		return call
	}
	if k.sdkName(call) != "" {
		return nil // It gives what is stored with the Flow.
	}
	if made := k.callee(call, given.scope, 0); made != nil {
		for _, answer := range k.returned(*made) {
			for _, part := range answer.Results {
				if found := k.changingPart(value{part, made.scope}, seen, depth+1); found != nil {
					return found
				}
			}
		}
		return nil
	}
	parts := slices.Clone(call.Args)
	if owner := argument(call, -1); owner != nil {
		parts = append([]ast.Expr{owner}, parts...)
	}
	return inside(parts...)
}

func (k *keys) changingVariable(name *ast.Ident, given value, seen map[ast.Expr]bool, depth int) ast.Expr {
	object := k.variable(name)
	if object == nil {
		return nil
	}
	if bound, ok := given.scope.lookup(object); ok {
		return k.changingPart(bound, seen, depth+1)
	}
	for _, call := range k.uses[object] {
		// "rand.Read(token)" fills it with something else each time.
		if called := k.called(call); called != nil && fillsBytes.MatchString(called.FullName()) {
			return call
		}
	}
	for _, each := range k.index.assigned[object] {
		if each.part == whole {
			if found := k.changingPart(value{each.from, given.scope}, seen, depth+1); found != nil {
				return found
			}
		}
	}
	return nil
}
