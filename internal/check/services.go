package check

import (
	"go/ast"
	"regexp"
	"strings"
)

// The list of calls is short on purpose. A call that is not in it is not told
// about.

var (
	httpDo     = regexp.MustCompile(`^\(\*net/http\.Client\)\.Do$`)
	httpPost   = regexp.MustCompile(`^(net/http|\(\*net/http\.Client\))\.(Post|PostForm)$`)
	restyPost  = regexp.MustCompile(`^\(\*(github\.com/go-resty/resty/v\d|resty\.dev/v\d)\.Request\)\.(Patch|Post)$`)
	stripeCall = regexp.MustCompile(`^(github\.com/stripe/stripe-go/v\d+(/\w+)+\.New` +
		`|\(\*?github\.com/stripe/stripe-go/v\d+(/\w+)+\.Client\)\.New` +
		`|\(\*?github\.com/stripe/stripe-go/v\d+\.v\d\w+Service\)\.Create)$`)
	mailCall = regexp.MustCompile(`^(net/smtp\.SendMail` +
		`|\(\*(gopkg\.in|github\.com/go-gomail)/(gomail\.v2|mail\.v2|gomail)\.Dialer\)\.DialAndSend` +
		`|\(\*github\.com/wneessen/go-mail\.Client\)\.(DialAndSend(WithContext)?|Send)` +
		`|\(\*github\.com/aws/aws-sdk-go-v2/service/ses(v2)?\.Client\)\.Send\w*Email` +
		`|\(\*github\.com/sendgrid/sendgrid-go\.Client\)\.Send(WithContext)?)$`)
	resendCall  = regexp.MustCompile(`^\(\*?github\.com/resend/resend-go/v\d\.\w+\)\.Send(WithContext|WithOptions)?$`)
	messageCall = regexp.MustCompile(`^(\(\*github\.com/twilio/twilio-go/rest/api/v2010\.ApiService\)\.Create(Call|Message)` +
		`|\(\*github\.com/slack-go/slack\.Client\)\.PostMessage(Context)?)$`)
	newRequest = regexp.MustCompile(`^net/http\.NewRequest(WithContext)?$`)
)

// service is a call that does something each time it is made.
type service struct {
	// takes says how to give it a key, with KEY in its place. It is empty when
	// the call takes none.
	takes string
	// perhaps is true when only some of those that get the key look at it.
	perhaps bool
	again   string
}

// withoutAKey returns the service that a call is for, when it gets no key. It is
// nil when nobody can tell.
func (k *keys) withoutAKey(call *ast.CallExpr, around *scope) *service {
	found := k.service(call, around)
	if found != nil && found.takes != "" && k.mayBeGiven(call, around) {
		return nil
	}
	return found
}

func (k *keys) service(call *ast.CallExpr, around *scope) *service {
	called := k.called(call)
	if called == nil {
		return nil
	}
	const request = "sends the request a second time"
	const mail = "sends the mail a second time"
	name := called.FullName()
	switch {
	case httpDo.MatchString(name):
		if !k.changesMore(argument(call, 0), around) {
			return nil
		}
		return &service{k.code(call.Args[0]) + `.Header.Set("Idempotency-Key", KEY)`, true, request}
	case httpPost.MatchString(name):
		return &service{
			"make it with http.NewRequestWithContext and client.Do, which takes a header: " +
				`request.Header.Set("Idempotency-Key", KEY)`, true, request,
		}
	case restyPost.MatchString(name):
		return &service{`SetHeader("Idempotency-Key", KEY)`, true, request}
	case stripeCall.MatchString(name):
		return &service{
			"params.SetIdempotencyKey(KEY)", false,
			"makes a second one, because Stripe's library sends a new key with each call",
		}
	case resendCall.MatchString(name):
		return &service{"SendWithOptions and &resend.SendEmailOptions{IdempotencyKey: KEY}", false, mail}
	case mailCall.MatchString(name):
		return &service{"", false, mail}
	case messageCall.MatchString(name):
		return &service{"", false, "sends the message a second time"}
	}
	return nil
}

// changesMore is true for a request that is a POST or a PATCH. A second PUT or
// DELETE leaves everything as the first one did.
func (k *keys) changesMore(request ast.Expr, around *scope) bool {
	found := k.values(value{request, around})
	if found.open || len(found.values) == 0 {
		return false
	}
	for _, each := range found.values {
		call, ok := each.expr.(*ast.CallExpr)
		if !ok {
			return false
		}
		called := k.called(call)
		if called == nil || !newRequest.MatchString(called.FullName()) {
			return false
		}
		place := 0
		if strings.HasSuffix(called.Name(), "Context") {
			place = 1
		}
		method := strings.ToUpper(k.oneText(value{argument(call, place), each.scope}))
		if method != "POST" && method != "PATCH" {
			return false
		}
	}
	return true
}
