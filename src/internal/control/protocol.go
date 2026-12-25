package control

import (
	"encoding/json"
	"errors"
	"io"
)

type State struct {
	Mining, Visible                       bool
	Proxy, Phase, Headers, Traffic, Event string
	Hops, Peers, Exits                    int
}

func (s State) Active() bool { return s.Mining || s.Visible || s.Proxy != "" }

type Request struct {
	Action string
	Hops   int
}
type Reply struct {
	State State
	Error string
}

// Client exchanges requests with a node over its local control connection.
type Client struct {
	encoder *json.Encoder
	decoder *json.Decoder
}

func NewClient(connection io.ReadWriter) *Client {
	return &Client{json.NewEncoder(connection), json.NewDecoder(connection)}
}

func (client *Client) Send(action string, hops int) (State, error) {
	if err := client.encoder.Encode(Request{action, hops}); err != nil {
		return State{}, err
	}
	var response Reply
	if err := client.decoder.Decode(&response); err != nil {
		return State{}, err
	}
	if response.Error != "" {
		return response.State, errors.New(response.Error)
	}
	return response.State, nil
}
