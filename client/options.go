package client

type Option func(*Client)

func WithAddress(address string) Option {
	return func(c *Client) {
		c.address = address
	}
}

func WithClientID(clientID string) Option {
	return func(c *Client) {
		c.clientID = clientID
	}
}
