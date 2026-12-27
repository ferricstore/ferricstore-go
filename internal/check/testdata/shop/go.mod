module example.com/shop

go 1.24

require (
	example.com/elsewhere v0.0.0
	github.com/ferricstore/ferricstore-go v0.0.0
	github.com/go-resty/resty/v2 v2.0.0
	github.com/google/uuid v0.0.0
	github.com/resend/resend-go/v2 v2.0.0
	github.com/slack-go/slack v0.0.0
	github.com/stripe/stripe-go/v82 v82.0.0
)

replace (
	example.com/elsewhere => ./stubs/example.com/elsewhere
	github.com/ferricstore/ferricstore-go => ../../../..
	github.com/go-resty/resty/v2 => ./stubs/github.com/go-resty/resty/v2
	github.com/google/uuid => ./stubs/github.com/google/uuid
	github.com/resend/resend-go/v2 => ./stubs/github.com/resend/resend-go/v2
	github.com/slack-go/slack => ./stubs/github.com/slack-go/slack
	github.com/stripe/stripe-go/v82 => ./stubs/github.com/stripe/stripe-go/v82
)
