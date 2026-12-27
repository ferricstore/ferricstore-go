package check

import (
	"fmt"
	"strings"
	"testing"
)

// These rules only recommend. Advice that is wrong for the place does harm all
// the same: a key that is the same for two payments makes the second one
// disappear.

// thinking checks a workflow whose only state does this.
func thinking(body, more string) string {
	imports := ""
	for _, each := range []struct{ path, name string }{
		{"net/http", "http."}, {"net/smtp", "smtp."}, {"database/sql", "sql."}, {"github.com/google/uuid", "uuid."},
		{"github.com/stripe/stripe-go/v82", "stripe."}, {"github.com/stripe/stripe-go/v82/charge", "charge."},
		{"github.com/go-resty/resty/v2", "resty."}, {"github.com/slack-go/slack", "slack."}, {"time", "time."},
		{"github.com/resend/resend-go/v2", "resend."}, {"example.com/elsewhere", "elsewhere."}, {"fmt", "fmt."},
		{"math/rand", "rand."}, {"strings", "strings."}, {"errors", "errors."}, {"log", "log."},
		{"bytes", "bytes."}, {"encoding/json", "json."}, {"net/url", "url."},
	} {
		if strings.Contains(body+more, each.name) {
			imports += fmt.Sprintf("import %q\n", each.path)
		}
	}
	return imports + single(body+"\n"+done) + more
}

const aStableKey = `w.ID()+":charge"`

// FLOW101: a call that is not safe to repeat

func TestAKnownCallWithoutAKey(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{
		"post":           `http.Post("https://bank", "text/plain", nil)`,
		"form":           `http.PostForm("https://bank", nil)`,
		"body":           `http.Post("https://bank", "text/plain", strings.NewReader("1"))`,
		"client":         `(&http.Client{}).Post("https://bank", "text/plain", nil)`,
		"default client": `http.DefaultClient.PostForm("https://bank", nil)`,
		"request":        "r, _ := http.NewRequest(\"POST\", \"https://bank\", nil)\nhttp.DefaultClient.Do(r)",
		"with context":   "r, _ := http.NewRequestWithContext(ctx, http.MethodPatch, \"u\", nil)\nr.Header.Set(\"Accept\", \"json\")\nhttp.DefaultClient.Do(r)",
		"signed":         "r, _ := http.NewRequest(\"POST\", \"https://bank\", nil)\nr.Header = http.Header{\"Accept\": {\"json\"}}\nhttp.DefaultClient.Do(r)",
		"stripe":         `charge.New(&stripe.ChargeParams{Amount: stripe.Int64(100)})`,
		"stripe client":  `stripe.NewClient("key").V1Charges.Create(ctx, &stripe.ChargeCreateParams{})`,
		"stripe later":   "params := &stripe.ChargeParams{}\nparams.Amount = stripe.Int64(1)\ncharge.New(params)",
		"resty":          `resty.New().R().SetHeader("Accept", "json").Post("https://bank")`,
		"resty later":    "r := resty.New().R()\nr.SetBody(1)\nr.Post(\"https://bank\")",
		"mail":           `smtp.SendMail("mail", nil, "me", nil, nil)`,
		"slack":          `slack.New("key").PostMessage("c")`,
		"resend":         `resend.NewClient("key").Emails.Send(&resend.SendEmailRequest{})`,
		"resend options": `resend.NewClient("key").Emails.SendWithOptions(ctx, &resend.SendEmailRequest{}, nil)`,
		"deferred":       `defer http.Post("https://bank", "text/plain", nil)`,
		"parallel":       `go func() { http.Post("https://bank", "text/plain", nil) }()`,
		"in a condition": `if _, err := http.Post("https://bank", "text/plain", nil); err != nil { return nil, err }`,
	} {
		t.Run(name, func(t *testing.T) {
			one := checkCode(t, thinking(body, "")).only("FLOW101 recommendation think")
			contains(t, one.Fix, `w.ID()+":think"`)
			contains(t, one.Why, "runs again")
		})
	}
}

func TestACallThatIsLeftAlone(t *testing.T) {
	t.Parallel()
	request := "r, _ := http.NewRequest(\"POST\", \"https://bank\", nil)\n%s\nhttp.DefaultClient.Do(r)"
	for name, body := range map[string]string{
		// The key is there.
		"header":            fmt.Sprintf(request, `r.Header.Set("Idempotency-Key", `+aStableKey+`)`),
		"other case":        fmt.Sprintf(request, `r.Header.Add("idempotency-key", `+aStableKey+`)`),
		"constant":          fmt.Sprintf(request, "const name = \"Idempotency-Key\"\nr.Header.Set(name, "+aStableKey+")"),
		"PayPal":            fmt.Sprintf(request, `r.Header.Set("PayPal-Request-Id", `+aStableKey+`)`),
		"index":             fmt.Sprintf(request, `r.Header["Idempotency-Key"] = []string{`+aStableKey+`}`),
		"new header":        fmt.Sprintf(request, `r.Header = http.Header{"Idempotency-Key": {`+aStableKey+`}}`),
		"header variable":   fmt.Sprintf(request, "h := http.Header{}\nh.Set(\"Idempotency-Key\", "+aStableKey+")\nr.Header = h"),
		"set by a function": fmt.Sprintf(request, `withKey(r, w)`),
		"stripe":            "params := &stripe.ChargeParams{}\nparams.SetIdempotencyKey(" + aStableKey + ")\ncharge.New(params)",
		"stripe field":      "params := &stripe.ChargeParams{}\nparams.IdempotencyKey = stripe.String(" + aStableKey + ")\ncharge.New(params)",
		"stripe literal":    `charge.New(&stripe.ChargeParams{Params: stripe.Params{IdempotencyKey: stripe.String(` + aStableKey + `)}})`,
		"stripe function":   `charge.New(chargeOf(w))`,
		"resty":             `resty.New().R().SetHeader("Idempotency-Key", ` + aStableKey + `).Post("https://bank")`,
		"resty table":       `resty.New().R().SetHeaders(map[string]string{"Idempotency-Key": ` + aStableKey + `}).Post("https://bank")`,
		"resty later":       "r := resty.New().R()\nr.SetHeader(\"Idempotency-Key\", " + aStableKey + ")\nr.Post(\"https://bank\")",
		"resend": `resend.NewClient("key").Emails.SendWithOptions(ctx, &resend.SendEmailRequest{}, ` +
			`&resend.SendEmailOptions{IdempotencyKey: ` + aStableKey + `})`,
		// Nobody can tell whether it is there.
		"signed elsewhere": fmt.Sprintf(request, `elsewhere.Sign(r)`),
		"headers":          fmt.Sprintf(request, `r.Header = elsewhere.Headers()`),
		"body": "body, _ := json.Marshal(map[string]any{\"idempotency_key\": " + aStableKey + "})\n" +
			"r, _ := http.NewRequest(\"POST\", \"u\", bytes.NewReader(body))\nhttp.DefaultClient.Do(r)",
		"form":            `http.PostForm("u", url.Values{"idempotency_key": {` + aStableKey + `}})`,
		"encoded":         `http.Post("u", "", strings.NewReader(url.Values{"idempotency_key": {` + aStableKey + `}}.Encode()))`,
		"request id":      fmt.Sprintf(request, `r.Header.Set("X-Request-Id", w.ID())`),
		"unknown name":    `resty.New().R().SetHeaders(elsewhere.Table()).Post("https://bank")`,
		"unknown request": `http.DefaultClient.Do(elsewhere.Request())`,
		// A second time changes nothing.
		"get":        `http.Get("https://bank")`,
		"put":        "r, _ := http.NewRequest(\"PUT\", \"https://bank\", nil)\nhttp.DefaultClient.Do(r)",
		"resty get":  `resty.New().R().Get("https://bank")`,
		"stripe get": `charge.Get("ch_1", nil)`,
		// Something else, or not known.
		"unknown method": "r, _ := http.NewRequest(w.Type(), \"https://bank\", nil)\nhttp.DefaultClient.Do(r)",
		"own post":       `Post("https://bank")`,
		"another post":   `elsewhere.Post("https://bank")`,
		"only made":      "send := func() { http.Post(\"https://bank\", \"\", nil) }\n_ = send",
	} {
		t.Run(name, func(t *testing.T) {
			checkCode(t, thinking(body, `
func Post(url string) {}
func withKey(r *http.Request, w W) { r.Header.Set("Idempotency-Key", w.ID()+":charge") }
func chargeOf(w W) *stripe.ChargeParams {
	params := &stripe.ChargeParams{}
	params.SetIdempotencyKey(w.ID()+":charge")
	return params
}`)).finds()
		})
	}
}

func TestCodeThatNoHandlerCallsIsLeftAlone(t *testing.T) {
	checkCode(t, thinking("", "\nfunc shop() { http.Post(\"https://shop\", \"\", nil) }")).finds()
}

func TestFunctionsOfYourOwnAreFollowed(t *testing.T) {
	bank := `package bank

import "net/http"

type Bank struct{ http *http.Client }

func New() *Bank { return &Bank{http.DefaultClient} }

func (b *Bank) Pay(total any) error {
	_, err := b.http.Post("https://bank", "text/plain", nil)
	return err
}
`
	result := checkFiles(t, map[string]string{
		"bank/bank.go": bank,
		"app/main.go":  source("import \"example.com/shop/bank\"\nvar b = bank.New()\n" + single("if err := b.Pay(w.Payload()); err != nil { return nil, err }\n"+done)),
	})
	one := result.only("FLOW101 recommendation think")
	result.isAt(one, "b.http.Post")
	// The function has no WorkflowContext: the handler has to make the key.
	contains(t, one.Fix, "hand it to this function")
}

func TestWhatAStepRunsCanRunTwice(t *testing.T) {
	t.Parallel()
	for name, run := range map[string]string{
		"literal": `func() (any, error) { return http.Post("https://bank", "", nil) }`,
		"named":   `pay`,
		"wrapped": `func() (any, error) { return pay() }`,
		"made":    `payer(5)`,
	} {
		t.Run(name, func(t *testing.T) {
			// After the step the Flow is in the next state, and that one runs again.
			checkCode(t, "import \"net/http\"\n"+single(`
		step, err := w.Step(ctx, "pay", `+run+`, "ship")
		if err != nil { return nil, err }
		_ = step
		return ship(ctx, w)`, `agent.State("ship", ship)`)+`
func pay() (any, error) { return http.Post("https://bank", "", nil) }
func payer(n int) func() (any, error) { return func() (any, error) { return http.Post("https://bank", "", nil) } }
func ship(ctx context.Context, w W) (Outcome, error) {
	http.Post("https://post", "", nil)
	return ferricstore.CompleteWith(nil), nil
}`).goes(map[string]string{"think": "ship", "ship": "completed"}).hasStates("FLOW101", "ship", "think")
		})
	}
}

// hasStates checks which states a rule is about, in any order.
func (c *checked) hasStates(code string, want ...string) {
	c.t.Helper()
	got := map[string]bool{}
	for _, each := range c.report.diagnostics {
		if each.Code != code {
			c.t.Errorf("unexpected %+v", each)
		} else {
			got[*each.State] = true
		}
	}
	for _, state := range want {
		if !got[state] {
			c.t.Errorf("no %s about %q", code, state)
		}
	}
	if len(c.report.diagnostics) != len(want) {
		c.t.Errorf("%d diagnostics, want %d", len(c.report.diagnostics), len(want))
	}
}

func TestCallsAfterAReservationAreLeftAlone(t *testing.T) {
	code := thinking(`
		effect, err := w.Client.EffectReserve(ctx, w.ID(), "pay", "payment", ferricstore.EffectReserveOptions{IdempotencyKey: `+aStableKey+`})
		if err != nil { return nil, err }
		if effect.Decision == "reserved" { http.Post("https://bank", "", nil) }`, "")
	checkCode(t, code).finds()
	// Nobody looks at what the server decided.
	checkAgain(t, strings.ReplaceAll(code, `effect.Decision == "reserved"`, `effect.ID == ""`)).finds("FLOW101 recommendation think")
}

// The key has to be right for the place

func TestAStateThatComesAgainNeedsTheRoundInTheKey(t *testing.T) {
	code := "import \"github.com/stripe/stripe-go/v82\"\nimport \"github.com/stripe/stripe-go/v82/charge\"\n" + single(`
		charge.New(&stripe.ChargeParams{})
		next := ferricstore.TransitionTo("wait", nil)
		next.RunAtMS = 5
		return next, nil`, state("wait", `if w.Payload() == nil { return ferricstore.TransitionTo("NEXT", nil), nil }; `+done))
	contains(t, checkCode(t, strings.ReplaceAll(code, "NEXT", "think")).only("FLOW101 recommendation think").Fix, "round")
	lacks(t, checkAgain(t, strings.ReplaceAll(code, "NEXT", "wait")).only("FLOW101 recommendation think").Fix, "round")
}

func TestAStepThatMayRunFromItsOwnStateIsNoRound(t *testing.T) {
	one := checkCode(t, `import "net/http"
func pay(ctx context.Context, w W) (Outcome, error) {
	step, err := w.Step(ctx, "pay", func() (any, error) { return http.Post("https://bank", "", nil) }, "paid")
	if err != nil { return nil, err }
	return step.OutcomeOr(ferricstore.CompleteWith(nil)), nil
}
func main() { flows.Workflow("order", "new").State("new", pay).State("paid", pay) }`).only("FLOW101 recommendation new")
	lacks(t, one.Fix, "round")
}

func TestACallInALoopNeedsTheItemInTheKey(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{
		"range":    "for range 3 { http.Post(\"https://bank\", \"\", nil) }",
		"for":      "for i := 0; i < 3; i++ { http.Post(\"https://bank\", \"\", nil) }",
		"function": "for range 3 { pay() }",
		"none":     "pay()",
	} {
		t.Run(name, func(t *testing.T) {
			one := checkCode(t, thinking(body, "\nfunc pay() { http.Post(\"https://bank\", \"\", nil) }")).only("FLOW101 recommendation think")
			if name == "none" {
				lacks(t, one.Fix, "loop")
			} else {
				contains(t, one.Fix, "loop")
			}
		})
	}
}

func TestTwoCallsOfAStateNeedTwoKeys(t *testing.T) {
	result := checkCode(t, thinking("http.Post(\"https://a\", \"\", nil)\nhttp.Post(\"https://b\", \"\", nil)", "")).
		finds("FLOW101 recommendation think", "FLOW101 recommendation think")
	for _, each := range result.report.diagnostics {
		contains(t, each.Fix, "give each a key of its own")
	}
}

func TestIDsAreUniqueOnlyInTheirPartition(t *testing.T) {
	for _, start := range []string{
		`agent.Start(context.Background(), "a", nil, ferricstore.CreateOptions{PartitionKey: "shop"})`,
		`client.Create(context.Background(), ferricstore.CreateOptions{Type: "agent", State: "think", PartitionKey: "shop"})`,
	} {
		one := checkAgain(t, "import \"net/http\"\n"+single("http.Post(\"https://a\", \"\", nil)\n"+done, start)).only("FLOW101 recommendation think")
		contains(t, one.Fix, `w.PartitionKey()+":"+w.ID()+":think"`)
	}
}

func TestTheContextMayHaveAnotherName(t *testing.T) {
	one := checkCode(t, `import "net/http"
func main() {
	flows.Workflow("order", "new").State("new", func(ctx context.Context, flow W) (Outcome, error) {
		http.Post("https://bank", "", nil)
		return ferricstore.CompleteWith(nil), nil
	})
}`).only("FLOW101 recommendation new")
	contains(t, one.Fix, `flow.ID()+":new"`)
}

func TestOneLineThatSeveralStatesReachIsToldOnce(t *testing.T) {
	one := checkCode(t, "import \"net/http\"\n"+single("tell(w)\nreturn ferricstore.TransitionTo(\"ship\", nil), nil", state("ship", "tell(w); "+done))+
		"\nfunc tell(w W) { http.Post(\"https://shop\", \"\", nil) }").only("FLOW101 recommendation think")
	contains(t, one.Message, `"ship"`)
	// Two states with one key would be one request for the service.
	contains(t, one.Fix, "each state")
}

// FLOW102: a key that is new each time

func TestAKeyThatIsNewEachTime(t *testing.T) {
	t.Parallel()
	calls := map[string]string{
		"header": "r, _ := http.NewRequest(\"POST\", \"u\", nil)\nr.Header.Set(\"Idempotency-Key\", KEY)\nhttp.DefaultClient.Do(r)",
		"stripe": "p := &stripe.ChargeParams{}\np.SetIdempotencyKey(KEY)\ncharge.New(p)",
		"field":  `charge.New(&stripe.ChargeParams{Params: stripe.Params{IdempotencyKey: stripe.String(KEY)}})`,
		"other":  `elsewhere.Pay(100, KEY)`,
		"own":    `own(100, KEY)`,
		"effect": `w.Client.EffectReserve(ctx, w.ID(), "pay", "payment", ferricstore.EffectReserveOptions{IdempotencyKey: KEY})`,
		"named":  "name := KEY\nelsewhere.Pay(100, name)",
	}
	for name, made := range map[string]string{
		"uuid":     `uuid.NewString()`,
		"uuid4":    `uuid.New().String()`,
		"must":     `uuid.Must(uuid.NewRandom()).String()`,
		"sum":      `w.ID() + uuid.NewString()`,
		"format":   `fmt.Sprintf("%s:%d", w.ID(), time.Now().Unix())`,
		"random":   `fmt.Sprint(rand.Int())`,
		"helper":   `newKey()`,
		"variable": `runID`,
		"fence":    `fmt.Sprint(w.ID(), w.Job.FencingToken)`,
		"lease":    `w.Job.LeaseToken`,
		"replaced": `strings.ReplaceAll(uuid.NewString(), "-", "")`,
	} {
		for call, code := range calls {
			t.Run(name+" "+call, func(t *testing.T) {
				one := checkCode(t, thinking(strings.ReplaceAll(code, "KEY", made), `
var runID = uuid.NewString()
func newKey() string { return uuid.NewString() }
func own(total int, idempotencyKey string) {}`)).only("FLOW102 recommendation think")
				contains(t, one.Fix, `w.ID()+":think"`)
			})
		}
	}
}

func TestAKeyThatStaysTheSame(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{
		"name based": `elsewhere.Pay(1, uuid.NewSHA1(uuid.NameSpaceURL, []byte(w.ID())).String())`,
		// The key is stored, and stays the same.
		"step": "step, err := w.Step(ctx, \"key\", func() (any, error) { return uuid.NewString(), nil }, \"think\")\n" +
			"if err != nil { return nil, err }\nelsewhere.Pay(1, step.Result().(string))",
		"value":   `elsewhere.Pay(1, w.Value("key").(string))`,
		"payload": `elsewhere.Pay(1, w.Payload().(string))`,
		"id":      `elsewhere.Pay(1, w.Job.ID)`,
		// The time is no part of the key.
		"time":    `elsewhere.Pay(int(time.Now().Unix()), ` + aStableKey + `)`,
		"unknown": `elsewhere.Pay(1, elsewhere.Next(1))`,
	} {
		t.Run(name, func(t *testing.T) { checkCode(t, thinking(body, "")).finds() })
	}
}

func TestWhatACallerMakesIsToldOnce(t *testing.T) {
	result := checkCode(t, thinking("pay(uuid.NewString())", `
func pay(idempotencyKey string) { charge.New(params(idempotencyKey)) }
func params(idempotencyKey string) *stripe.ChargeParams {
	p := &stripe.ChargeParams{}
	p.SetIdempotencyKey(idempotencyKey)
	return p
}`))
	result.isAt(result.only("FLOW102 recommendation think"), "pay(uuid.NewString())")
}

// All of them

func TestARecommendationCanBeKeptQuiet(t *testing.T) {
	result := checkCode(t, thinking(`
		http.Post("https://log", "", nil) // flow: ignore FLOW101 a second line in the log is fine
		http.Post(
			"https://log", "", nil,
		) // flow: ignore FLOW101
		db.Exec("INSERT INTO log VALUES (1)") // flow: ignore FLOW103
		elsewhere.Pay(1, uuid.NewString()) // flow: ignore FLOW102`, "\nvar db *sql.DB")).finds()
	if result.report.suppressed != 4 {
		t.Errorf("%d suppressed", result.report.suppressed)
	}
}

func TestHelpersThatCallEachOtherManyTimesAreReadOnce(t *testing.T) {
	// Twelve helpers that call the next one four times make sixteen million ways to
	// the SQL.
	var helpers strings.Builder
	for n := range 12 {
		fmt.Fprintf(&helpers, "func step%d() {\n%s}\n", n, strings.Repeat(fmt.Sprintf("step%d()\n", n+1), 4))
	}
	checkCode(t, thinking("step0()", "\nvar db *sql.DB\n"+helpers.String()+
		"func step12() { db.Exec(\"UPDATE wallets SET total = total + 1\") }")).finds("FLOW103 recommendation think")
}
