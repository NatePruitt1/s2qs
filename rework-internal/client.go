package reworkinternal

type ClientConfig struct{}

func (cfg *ClientConfig) ToClient() Client {
	return nil
}

type Client interface {
	Send(msg *Message)
}
