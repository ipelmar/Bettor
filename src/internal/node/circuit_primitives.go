package node

import (
	"context"
	"encoding/json"
	"errors"
	"net"
)

// circuitPrimitiveRequest exposes routing operations without contact keys or
// session state. Destination is an opaque, verified Bettor relay ticket.
type circuitPrimitiveRequest struct {
	Operation   string      `json:"operation"`
	Destination *WorkTicket `json:"destination,omitempty"`
	Mailbox     string      `json:"mailbox,omitempty"`
	Handle      [32]byte    `json:"handle,omitempty"`
	Record      []byte      `json:"record,omitempty"`
}

func (localNode *RelayNode) openCircuitPrimitive(ctx context.Context, request circuitPrimitiveRequest) (net.Conn, json.RawMessage, error) {
	if localNode.circuitHopCount() < 2 {
		return nil, nil, errors.New("private circuits require at least two hops")
	}
	command := circuitCommand{Mailbox: request.Mailbox, Handle: request.Handle, Record: request.Record}
	switch request.Operation {
	case "prepare":
		command.Action = "prepare"
	case "attach":
		if request.Destination == nil {
			return nil, nil, errors.New("route destination is required")
		}
		command.Action = "join"
	case "directory-get":
		command.Action = "lookup"
	case "directory-put":
		command.Action = "publish"
	case "provider-get":
		command.Action = "provider-lookup"
	case "provider-put":
		command.Action = "provider-publish"
	case "inbox-get":
		command.Action = "inbox-lookup"
	case "inbox-put":
		command.Action = "inbox-publish"
	default:
		return nil, nil, errors.New("unsupported circuit primitive")
	}
	connection, destination, err := localNode.openPrivateCircuit(ctx, request.Destination, command)
	if err != nil {
		return nil, nil, err
	}
	metadata, err := json.Marshal(destination)
	if err != nil {
		connection.Close()
		return nil, nil, err
	}
	return connection, metadata, nil
}
