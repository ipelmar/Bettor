package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"bettor/src/internal/node"
	"bettor/src/internal/relaytor"
)

func configureRelaytor(dataDirectory string, printID bool, recipient, listenFile, joinFile string) (func(context.Context, *node.RelayNode) error, bool, error) {
	selected := 0
	for _, enabled := range []bool{printID, recipient != "", listenFile != "", joinFile != ""} {
		if enabled {
			selected++
		}
	}
	if selected == 0 {
		return nil, false, nil
	}
	if selected > 1 {
		return nil, false, errors.New("choose one Relaytor command")
	}
	key, err := node.LoadRelaytorKey(dataDirectory)
	if err != nil {
		return nil, false, err
	}
	contact := relaytor.ContactForKey(key)
	if printID {
		fmt.Println(contact.String())
		return nil, true, nil
	}
	if recipient != "" {
		remote, err := relaytor.ParseContactID(recipient)
		if err != nil {
			return nil, true, err
		}
		invite, err := relaytor.NewInvite(contact, remote)
		if err == nil {
			fmt.Println(invite.Encode())
		}
		return nil, true, err
	}

	filename := joinFile
	if listenFile != "" {
		filename = listenFile
	}
	file, err := os.Open(filename)
	if err != nil {
		return nil, false, err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, 1025))
	if err != nil {
		return nil, false, err
	}
	if len(raw) > 1024 {
		return nil, false, errors.New("Relaytor invite file is too large")
	}
	invite, err := relaytor.ParseInvite(strings.TrimSpace(string(raw)))
	if err != nil {
		return nil, false, err
	}
	if listenFile != "" && invite.Sender != contact || joinFile != "" && invite.Recipient != contact {
		return nil, false, errors.New("Relaytor invite belongs to a different contact or role")
	}
	session := node.RelaytorSession{
		Invite: invite, PrivateKey: key, Listen: listenFile != "",
		OnPublished:  func() { fmt.Fprintln(os.Stderr, "Relaytor offer published through Bettor. Waiting for contact…") },
		OnOfferFound: func() { fmt.Fprintln(os.Stderr, "Relaytor contact offer found. Building the meeting circuit…") },
	}
	return func(ctx context.Context, localNode *node.RelayNode) error {
		fmt.Fprintln(os.Stderr, "Waiting for a Relaytor circuit…")
		connection, err := localNode.OpenRelaytorSession(ctx, session)
		if err != nil {
			return err
		}
		defer connection.Close()
		stop := context.AfterFunc(ctx, func() { connection.Close() })
		defer stop()
		fmt.Fprintln(os.Stderr, "Relaytor contact authenticated. Type a message and press Enter.")
		go func() {
			_, _ = io.Copy(connection, os.Stdin)
			if secured, ok := connection.(interface{ CloseWrite() error }); ok {
				_ = secured.CloseWrite()
			}
		}()
		_, err = io.Copy(os.Stdout, connection)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}, false, nil
}
