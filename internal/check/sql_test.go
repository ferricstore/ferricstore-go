package check

import (
	"fmt"
	"strings"
	"testing"
)

// FLOW103: SQL that is not safe to repeat

func running(statement string) string {
	return thinking(fmt.Sprintf("db.ExecContext(ctx, %q)", statement), "\nvar db *sql.DB")
}

func TestAChangeByAnAmount(t *testing.T) {
	t.Parallel()
	for _, statement := range []string{
		"UPDATE accounts SET balance = balance - 100 WHERE id = $1",
		"update accounts set balance=balance+$1 where id=$2",
		"UPDATE accounts SET balance = $1 + balance",
		"UPDATE accounts AS a SET balance = a.balance - :total WHERE a.id = :id",
		"UPDATE bank.accounts SET note = 'x', balance = accounts.balance - 1",
		`UPDATE "accounts" SET "balance" = "balance" - 1`,
		"UPDATE accounts SET balance = COALESCE(balance, 0) + 1",
		"UPDATE accounts SET balance = (balance - 1)",
		"UPDATE stock SET pieces = pieces - 1 WHERE id = 7 AND pieces > 0",
		"WITH old AS (SELECT 1) UPDATE accounts SET balance = balance - 1",
		"-- take the money\nUPDATE accounts\nSET\n  balance = balance - 1",
		"SELECT 1; UPDATE accounts SET balance = balance - 1",
		"INSERT INTO n (k, n) VALUES (1, 1) ON CONFLICT (k) DO UPDATE SET n = n.n + EXCLUDED.n",
		"INSERT INTO n (k, n) VALUES (1, 1) ON DUPLICATE KEY UPDATE n = n + 1",
	} {
		t.Run(statement, func(t *testing.T) {
			one := checkCode(t, running(statement)).only("FLOW103 recommendation think")
			contains(t, one.Fix, `w.ID()+":think"`, "transaction")
			lacks(t, one.Message, "?")
		})
	}
}

func TestAnInsertIsAQuestion(t *testing.T) {
	t.Parallel()
	for _, statement := range []string{
		"INSERT INTO payments (total) VALUES ($1)",
		"insert into shop.payments values ($1) returning id",
		"INSERT INTO payments SELECT * FROM carts",
		"INSERT INTO payments (text) VALUES ('ON CONFLICT DO NOTHING')",
		"INSERT INTO payments (text) VALUES (1) -- ON CONFLICT DO NOTHING",
	} {
		t.Run(statement, func(t *testing.T) {
			one := checkCode(t, running(statement)).only("FLOW103 recommendation think")
			contains(t, one.Message, "?", "payments")
			contains(t, one.Fix, "unique", "ON CONFLICT DO NOTHING")
		})
	}
}

func TestSQLThatIsLeftAlone(t *testing.T) {
	t.Parallel()
	for _, statement := range []string{
		"UPDATE orders SET state = 'paid' WHERE id = $1",
		"UPDATE orders SET total = price + tax",
		"UPDATE orders SET note = 'n = n + 1'",
		"UPDATE orders SET total = (SELECT sum(total) + 1 FROM lines)",
		"UPDATE orders SET seen = GREATEST(seen, $1)",
		// The second run finds no such row any more.
		"UPDATE a SET balance = balance - 1, state = 'paid' WHERE id = 7 AND state = 'open'",
		"UPDATE a SET balance = balance - 1, paid_at = now() WHERE id = 7 AND paid_at IS NULL",
		"INSERT INTO payments (id) VALUES ($1) ON CONFLICT DO NOTHING",
		"INSERT INTO payments (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET n = EXCLUDED.n",
		"INSERT OR IGNORE INTO payments VALUES (?)",
		"INSERT IGNORE INTO payments VALUES (?)",
		"REPLACE INTO payments VALUES (?)",
		"INSERT INTO payments SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM payments WHERE id = 1)",
		"DELETE FROM carts WHERE id = $1",
		"SELECT total + 1 FROM orders",
		"insert the card", "UPDATE", "INSERT INTO", "'", "",
	} {
		t.Run(statement, func(t *testing.T) { checkCode(t, running(statement)).finds() })
	}
}

func TestWhereSQLIsRead(t *testing.T) {
	t.Parallel()
	const change = `"UPDATE a SET n = n + 1"`
	for body, isFound := range map[string]bool{
		`db.Exec(` + change + `)`:                              true,
		`db.QueryRow("INSERT INTO a VALUES (1) RETURNING id")`: true,
		`db.Exec(add)`:                                             true,
		`db.Exec("UPDATE a " + "SET n = n + 1")`:                   true,
		"s, _ := db.Prepare(" + change + ")\ns.Exec()":             true,
		"tx, _ := db.Begin()\ntx.ExecContext(ctx, " + change + ")": true,
		`elsewhere.DB{}.Exec(` + change + `)`:                      true,
		`log.Print(` + change + `)`:                                false,
		`db.Exec(fmt.Sprintf("UPDATE %s SET n = n + 1", w.ID()))`:  false,
		`db.Exec(w.ID())`:                                          false,
	} {
		t.Run(body, func(t *testing.T) {
			result := checkCode(t, thinking(body, "\nvar db *sql.DB\nconst add = "+change))
			if isFound {
				result.finds("FLOW103 recommendation think")
			} else {
				result.finds()
			}
		})
	}
}

const (
	saving      = `tx.Exec("INSERT INTO done (key) VALUES ($1) ON CONFLICT DO NOTHING", w.ID())`
	savingPlain = `tx.Exec("INSERT INTO done (key) VALUES ($1)", w.ID())`
	taking      = `tx.Exec("UPDATE accounts SET balance = balance - 100")`
)

const money = `
var db *sql.DB
func take(tx *sql.Tx) { ` + taking + ` }
func isNew(tx *sql.Tx, w W) (bool, error) {
	saved, err := ` + saving + `
	if err != nil { return false, err }
	count, err := saved.RowsAffected()
	return count == 1, err
}
func isDuplicate(err error) bool { return err != nil && strings.Contains(err.Error(), "duplicate key") }
`

func TestCodeThatDoesWhatTheAdviceSays(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{
		"rows":          "saved, err := " + saving + "\nif err != nil { return nil, err }\ncount, _ := saved.RowsAffected()\nif count == 1 { " + taking + " }",
		"leaves":        "saved, _ := " + saving + "\nif count, _ := saved.RowsAffected(); count == 0 { return ferricstore.CompleteWith(1), nil }\n" + taking,
		"function":      "if fresh, _ := isNew(tx, w); fresh { " + taking + " }",
		"both":          "fresh, err := isNew(tx, w)\nif err != nil { return nil, err }\nif fresh { take(tx) }",
		"negated":       "fresh, _ := isNew(tx, w)\nif !fresh { return ferricstore.CompleteWith(1), nil }\ntake(tx)",
		"switch":        "fresh, err := isNew(tx, w)\nswitch {\ncase err != nil: return nil, err\ncase fresh: take(tx)\n}",
		"unique":        "if _, err := " + savingPlain + "; isDuplicate(err) { return ferricstore.CompleteWith(1), nil } else if err != nil { return nil, err }\n" + taking,
		"unique inside": "if _, err := " + savingPlain + "; err != nil {\nif isDuplicate(err) { return ferricstore.CompleteWith(1), nil }\nreturn nil, err\n}\n" + taking,
		"looks first": "var there int\nerr := tx.QueryRow(\"SELECT 1 FROM done WHERE key = $1\", w.ID()).Scan(&there)\n" +
			"if errors.Is(err, sql.ErrNoRows) { " + savingPlain + "\n" + taking + " }",
		"looks at a count": "var there int\ntx.QueryRow(\"SELECT count(*) FROM done WHERE key = $1\", w.ID()).Scan(&there)\n" +
			"if there == 0 { " + savingPlain + "\n" + taking + " }",
	} {
		t.Run(name, func(t *testing.T) {
			checkCode(t, thinking("tx, _ := db.Begin()\n"+body, money)).finds()
		})
	}
}

func TestAKeyThatProtectsNothing(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{
		"nobody looks": saving + "\n" + taking,
		"other":        saving + "\nif w.Payload() != nil { " + taking + " }",
		"before":       taking + "\nif fresh, _ := isNew(tx, w); fresh { println(1) }",
		"after":        "fresh, _ := isNew(tx, w)\nif fresh { println(1) }\n" + taking,
		"only errors":  "if _, err := " + saving + "; err != nil { return nil, err }\n" + taking,
		"the account":  "var n int\ntx.QueryRow(\"SELECT balance FROM accounts\").Scan(&n)\nif n > 100 { " + taking + " }",
		"once of two":  "take(tx)\nif fresh, _ := isNew(tx, w); fresh { take(tx) }",
	} {
		t.Run(name, func(t *testing.T) {
			result := checkCode(t, thinking("tx, _ := db.Begin()\n"+body, money))
			for _, each := range result.found() {
				if !strings.HasPrefix(each, "FLOW103") {
					t.Errorf("found %s", each)
				}
			}
			if len(result.found()) != 1 {
				t.Errorf("found %q\n%s", result.found(), result.report.asText())
			}
		})
	}
}
