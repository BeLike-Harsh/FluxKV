package command

import "github.com/harsh/fluxkv/internal/protocol"

// Client represents the state of an individual connected client session.
type Client struct {
	InTransaction bool
	Queue         []*protocol.Command
	WatchedKeys   map[string]int64
}

// NewClient creates a new client state.
func NewClient() *Client {
	return &Client{
		InTransaction: false,
		Queue:         make([]*protocol.Command, 0),
		WatchedKeys:   make(map[string]int64),
	}
}
