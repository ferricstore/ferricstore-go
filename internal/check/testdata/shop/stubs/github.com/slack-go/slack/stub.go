package slack

type Client struct{}

func New(token string) *Client { return nil }
func (c *Client) PostMessage(channel string, options ...any) (string, string, error) {
	return "", "", nil
}
