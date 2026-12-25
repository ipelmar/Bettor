package cli

import (
	"bettor/src/internal/node"
	"context"
	"errors"
)

func configureRelaytor(dataDirectory string, printID bool, recipient, listenFile, joinFile string) (func(context.Context, *node.RelayNode) error, bool, error) {
	if printID || recipient != "" || listenFile != "" || joinFile != "" {
		return nil, true, errors.New("contact sessions now belong to Relaytor; use Signalator id, invite, listen, or join")
	}
	return nil, false, nil
}
