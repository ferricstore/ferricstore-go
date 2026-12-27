package resty

type Client struct{}
type Request struct{}
type Response struct{}

func New() *Client                                           { return nil }
func (c *Client) R() *Request                                { return nil }
func (r *Request) SetHeader(name, value string) *Request     { return r }
func (r *Request) SetHeaders(all map[string]string) *Request { return r }
func (r *Request) SetBody(body any) *Request                 { return r }
func (r *Request) Post(url string) (*Response, error)        { return nil, nil }
func (r *Request) Get(url string) (*Response, error)         { return nil, nil }
