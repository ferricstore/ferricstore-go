package resend

type SendEmailRequest struct{}
type SendEmailOptions struct{ IdempotencyKey string }
type EmailsSvc interface {
	Send(*SendEmailRequest) (*int, error)
	SendWithOptions(any, *SendEmailRequest, *SendEmailOptions) (*int, error)
}
type Client struct{ Emails EmailsSvc }

func NewClient(key string) *Client { return nil }
