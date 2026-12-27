package check

import (
	"regexp"
	"slices"
	"strings"
)

// This is no SQL parser. It finds the few forms that matter here, and says
// nothing about the rest.

var sqlToken = regexp.MustCompile(`(?is)` + strings.Join([]string{
	`(?P<space>\s+|--[^\n]*|/\*.*?\*/)`,
	`(?P<text>'(?:[^']|'')*')`,
	"(?P<quoted>\"(?:[^\"]|\"\")*\"|`[^`]*`|\\[[a-z_]\\w*\\])",
	`(?P<name>[\p{L}_][\p{L}\p{N}_]*)`,
	`(?P<number>\d+(?:\.\d+)?)`,
	`(?P<sign>::|\|\||<>|!=|<=|>=)`,
	`(?P<given>[:$@]\w+|\?)`,
	`(?P<other>.)`,
}, "|"))

var (
	sqlVerbs  = []string{"delete", "insert", "merge", "replace", "select", "update"}
	afterSet  = []string{"from", "limit", "order", "output", "returning", "where"}
	byAmount  = []string{"*", "+", "-", "/", "||"}
	orZero    = []string{"coalesce", "ifnull", "isnull", "nvl"}
	tokenKind = sqlToken.SubexpNames()
)

// statement is what one SQL statement does, and to which table.
type statement struct {
	verb, table string
	// change is "stock = stock - 1", when it changes a value by an amount.
	change string
	// keepsOneRow is true when a second time adds no second row, and savesAKey
	// when it also tells whether the row was new.
	keepsOneRow, savesAKey bool
}

type sqlPart struct {
	kind, text string
	begin, end int
	depth      int
}

func (t sqlPart) isName() bool { return t.kind == "name" || t.kind == "quoted" }

func (t sqlPart) isWord(words ...string) bool {
	return t.kind == "name" && slices.Contains(words, t.text)
}

// statementsIn reads the statements of a text. A text that is no SQL gives none.
func statementsIn(sql string) []statement {
	var found []statement
	for _, parts := range splitSQL(readSQL(sql), ";") {
		if one, ok := readStatement(sql, parts); ok {
			found = append(found, one)
		}
	}
	return found
}

func readSQL(sql string) []sqlPart {
	var parts []sqlPart
	depth := 0
	for _, match := range sqlToken.FindAllStringSubmatchIndex(sql, -1) {
		kind := ""
		for group := 1; group < len(tokenKind); group++ {
			if match[2*group] >= 0 {
				kind = tokenKind[group]
				break
			}
		}
		if kind == "space" {
			continue
		}
		text := sql[match[0]:match[1]]
		if text == ")" {
			depth = max(depth-1, 0)
		}
		clean := text
		if kind == "quoted" {
			clean = text[1 : len(text)-1]
		}
		parts = append(parts, sqlPart{kind, strings.ToLower(clean), match[0], match[1], depth})
		if text == "(" {
			depth++
		}
	}
	return parts
}

// splitSQL returns the parts between these signs, without those in brackets.
func splitSQL(parts []sqlPart, sign string) [][]sqlPart {
	var all [][]sqlPart
	begin := 0
	for place, part := range parts {
		if part.text == sign && part.kind == "other" && part.depth == 0 {
			all = append(all, parts[begin:place])
			begin = place + 1
		}
	}
	return append(all, parts[begin:])
}

func readStatement(sql string, parts []sqlPart) (statement, bool) {
	if len(parts) == 0 || !parts[0].isWord(append([]string{"with"}, sqlVerbs...)...) {
		return statement{}, false
	}
	first := findWord(parts, sqlVerbs...)
	if first < 0 {
		return statement{}, false
	}
	verb, rest := parts[first].text, parts[first+1:]
	var found statement
	var ok bool
	switch verb {
	case "insert", "replace":
		found, ok = readInsert(sql, verb, rest)
	case "update":
		found, ok = readUpdate(sql, rest)
	case "select":
		found, ok = readSelect(rest)
	}
	if ok && hasWords(parts[:first], -1, "do", "nothing") {
		// "WITH new AS (INSERT ... DO NOTHING RETURNING key) UPDATE ..." checks by itself.
		return statement{verb: verb, table: found.table, keepsOneRow: true}, true
	}
	return found, ok
}

func readInsert(sql, verb string, rest []sqlPart) (statement, bool) {
	into := findWord(rest, "into")
	// Between them: OR IGNORE, IGNORE, LOW_PRIORITY.
	if into < 0 || into > 2 || slices.ContainsFunc(rest[:into], func(part sqlPart) bool { return !part.isName() }) {
		return statement{}, false
	}
	table, after := readName(rest, into+1)
	if table == "" {
		return statement{}, false
	}
	tail := rest[after:]
	ignores := findWord(rest[:into], "ignore") >= 0 || hasWords(tail, -1, "do", "nothing") ||
		hasWords(tail, -1, "where", "not", "exists")
	found := statement{verb: "insert", table: table, savesAKey: ignores}
	found.keepsOneRow = ignores || verb == "replace" || findWord(rest[:into], "replace") >= 0
	if hasWords(tail, 0, "on", "conflict") || hasWords(tail, 0, "on", "duplicate", "key") {
		found.keepsOneRow = true
		if update := findWord(tail, "update"); update >= 0 {
			changes := tail[update+1:]
			if len(changes) > 0 && changes[0].isWord("set") {
				changes = changes[1:]
			}
			found.change = readChange(sql, changes)
		}
	}
	return found, true
}

func readUpdate(sql string, rest []sqlPart) (statement, bool) {
	begin := 0
	for begin < len(rest) && rest[begin].isWord("ignore", "low_priority", "only") {
		begin++
	}
	table, _ := readName(rest, begin)
	changes := findWord(rest, "set")
	if table == "" || changes < 0 {
		return statement{}, false
	}
	return statement{verb: "update", table: table, change: readChange(sql, rest[changes+1:])}, true
}

func readSelect(rest []sqlPart) (statement, bool) {
	source := slices.IndexFunc(rest, func(part sqlPart) bool { return part.isWord("from") })
	if source < 0 {
		return statement{}, false
	}
	table, _ := readName(rest, source+1)
	return statement{verb: "select", table: table}, table != ""
}

// readChange returns the first change by an amount after SET, as it is written.
func readChange(sql string, parts []sqlPart) string {
	var condition []sqlPart
	if end := findWord(parts, afterSet...); end >= 0 {
		parts, condition = parts[:end], parts[end:]
	}
	first := ""
	fixed := map[string]bool{}
	for _, part := range splitSQL(parts, ",") {
		equals := slices.IndexFunc(part, func(one sqlPart) bool { return one.text == "=" })
		if equals < 1 || !part[equals-1].isName() {
			continue
		}
		column := part[equals-1].text
		if !usesItself(column, part[equals+1:]) {
			fixed[column] = true
		} else if first == "" {
			first = strings.Join(strings.Fields(sql[part[0].begin:part[len(part)-1].end]), " ")
		}
	}
	// "SET state = 'paid', ... WHERE state = 'open'" finds nothing the second time.
	if slices.ContainsFunc(condition, func(part sqlPart) bool { return part.isName() && fixed[part.text] }) {
		return ""
	}
	return first
}

// usesItself is true when a value is the column with something added to it, or
// taken from it.
func usesItself(column string, value []sqlPart) bool {
	for place, part := range value {
		if !part.isName() || part.text != column {
			continue
		}
		first, last := place, place
		for first >= 2 && value[first-1].text == "." {
			first -= 2
		}
		for first > 0 && value[first-1].text == "(" {
			end := closing(value, first-1)
			isCall := first > 1 && value[first-2].isName()
			if isCall && !value[first-2].isWord(orZero...) || !isCall && end != last+1 {
				break
			}
			first, last = first-1, end
			if isCall {
				first--
			}
		}
		if first > 0 && slices.Contains(byAmount, value[first-1].text) ||
			last+1 < len(value) && slices.Contains(byAmount, value[last+1].text) {
			return true
		}
	}
	return false
}

func closing(parts []sqlPart, opening int) int {
	for place := opening + 1; place < len(parts); place++ {
		if parts[place].text == ")" && parts[place].depth == parts[opening].depth {
			return place
		}
	}
	return len(parts)
}

// readName returns the last part of "shop.payments", and where the text goes on.
func readName(parts []sqlPart, begin int) (string, int) {
	name := ""
	for begin < len(parts) && parts[begin].isName() {
		name = parts[begin].text
		begin++
		if begin >= len(parts) || parts[begin].text != "." {
			break
		}
		begin++
	}
	return name, begin
}

// findWord returns where the first of these words is, outside of brackets.
func findWord(parts []sqlPart, words ...string) int {
	return slices.IndexFunc(parts, func(part sqlPart) bool { return part.depth == 0 && part.isWord(words...) })
}

// hasWords is true when these words come one after the other. A depth of -1 is
// any.
func hasWords(parts []sqlPart, depth int, words ...string) bool {
	for begin := 0; begin+len(words) <= len(parts); begin++ {
		if depth >= 0 && parts[begin].depth != depth {
			continue
		}
		all := true
		for place, word := range words {
			all = all && parts[begin+place].isWord(word)
		}
		if all {
			return true
		}
	}
	return false
}
