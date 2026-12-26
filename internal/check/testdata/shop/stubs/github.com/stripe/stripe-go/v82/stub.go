package stripe

type Params struct{ IdempotencyKey *string }

func (p *Params) SetIdempotencyKey(key string) { p.IdempotencyKey = &key }

type ChargeParams struct {
	Params
	Amount *int64
}
type ChargeCreateParams struct {
	Params
	Amount *int64
}

func String(v string) *string { return &v }
func Int64(v int64) *int64    { return &v }

type Client struct{ V1Charges *v1ChargeService }

func NewClient(key string) *Client { return nil }

type v1ChargeService struct{}

func (v1ChargeService) Create(ctx any, params *ChargeCreateParams) (*int, error) { return nil, nil }
