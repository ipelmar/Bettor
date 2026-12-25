//go:build !nodht

package tests

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"bettor/src/internal/chatapi"
	"bettor/src/internal/node"
)

func TestRelaytorAPIChat(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	alice, bob, _, _ := relaytorTestNetwork(t, ctx)
	aliceSocket := startChatTestSocket(t, ctx, alice)
	bobSocket := startChatTestSocket(t, ctx, bob)

	status := chatRequest(t, bobSocket, chatapi.Request{Action: "status"})
	if status.Type != "status" || !status.Ready || len(status.Contact) != 43 {
		t.Fatalf("unexpected Bettor API status: %+v", status)
	}
	invite := chatRequest(t, aliceSocket, chatapi.Request{Action: "invite", Contact: status.Contact})
	if invite.Type != "invite" || invite.Invite == "" {
		t.Fatal("no invite from Bettor API")
	}
	first := openChatTestClient(t, aliceSocket, chatapi.Request{Action: "listen", Invite: invite.Invite})
	first.wait(t, "waiting", "Offer published through Bettor")
	second := openChatTestClient(t, bobSocket, chatapi.Request{Action: "join", Invite: invite.Invite})
	if first.wait(t, "connected", "").Peer != status.Contact {
		t.Fatal("Bettor authenticated unexpected recipient")
	}
	second.wait(t, "connected", "")
	first.send(t, chatapi.Request{Action: "send", Text: "hello from Alice"})
	second.wait(t, "message", "hello from Alice")
	second.send(t, chatapi.Request{Action: "send", Text: "hello from Bob"})
	first.wait(t, "message", "hello from Bob")
	first.send(t, chatapi.Request{Action: "eof"})
	second.wait(t, "closed", "")
}

func TestRelaytorIncomingCallIsFoundThroughBettorDHT(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	alice, bob, _, _ := relaytorTestNetwork(t, ctx)
	aliceSocket := startChatTestSocket(t, ctx, alice)
	bobSocket := startChatTestSocket(t, ctx, bob)

	bobID := chatRequest(t, bobSocket, chatapi.Request{Action: "status"}).Contact
	aliceID := chatRequest(t, aliceSocket, chatapi.Request{Action: "status"}).Contact
	first := openChatTestClient(t, aliceSocket, chatapi.Request{Action: "ring", Contact: bobID})
	first.wait(t, "waiting", "Incoming call published to the contact's encrypted Bettor inbox")
	incoming := chatRequest(t, bobSocket, chatapi.Request{Action: "incoming"})
	if incoming.Type != "incoming" || incoming.Invite == "" || incoming.Peer != aliceID {
		t.Fatalf("unexpected incoming call: %+v", incoming)
	}
	second := openChatTestClient(t, bobSocket, chatapi.Request{Action: "join", Invite: incoming.Invite})
	if first.wait(t, "connected", "").Peer != bobID {
		t.Fatal("incoming call did not authenticate the expected caller")
	}
	second.wait(t, "connected", "")
	first.send(t, chatapi.Request{Action: "send", Text: "call arrived from DHT"})
	second.wait(t, "message", "call arrived from DHT")
}

func startChatTestSocket(t *testing.T, parent context.Context, relay *node.RelayNode) string {
	t.Helper()
	data, err := os.MkdirTemp("", "bettor-chat-test.")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(data) })
	socket := filepath.Join(data, "chat.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan error, 1)
	go func() { done <- relay.ServeRelaytorAPI(ctx, listener, data) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return socket
}

type chatTestClient struct {
	conn    net.Conn
	encoder *json.Encoder
	decoder *json.Decoder
}

func openChatTestClient(t *testing.T, socket string, request chatapi.Request) chatTestClient {
	t.Helper()
	conn, err := net.Dial("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(20 * time.Second))
	client := chatTestClient{conn, json.NewEncoder(conn), json.NewDecoder(conn)}
	client.send(t, request)
	return client
}

func (client chatTestClient) send(t *testing.T, request chatapi.Request) {
	t.Helper()
	request.Version = chatapi.Version
	if err := client.encoder.Encode(request); err != nil {
		t.Fatal(err)
	}
}

func (client chatTestClient) wait(t *testing.T, kind, text string) chatapi.Event {
	t.Helper()
	for {
		var event chatapi.Event
		if err := client.decoder.Decode(&event); err != nil {
			t.Fatal(err)
		}
		if event.Type == "error" {
			t.Fatal(event.Text)
		}
		if event.Version != chatapi.Version {
			t.Fatalf("API version = %d", event.Version)
		}
		if event.Type == kind && (text == "" || event.Text == text) {
			return event
		}
	}
}

func chatRequest(t *testing.T, socket string, request chatapi.Request) chatapi.Event {
	t.Helper()
	client := openChatTestClient(t, socket, request)
	defer client.conn.Close()
	return client.wait(t, request.Action, "")
}

// This optional test exercises the independently built Signalator CLI.
func TestSignalatorCLIOverRelaytor(t *testing.T) {
	binary := os.Getenv("BETTOR_TEST_SIGNALATOR")
	if binary == "" {
		t.Skip("set BETTOR_TEST_SIGNALATOR to the Signalator binary")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	alice, bob, _, _ := relaytorTestNetwork(t, ctx)
	aliceSocket := startChatTestSocket(t, ctx, alice)
	bobSocket := startChatTestSocket(t, ctx, bob)
	command := func(socket string, args ...string) *exec.Cmd {
		return exec.CommandContext(ctx, binary, append([]string{"-socket", socket}, args...)...)
	}
	id, err := command(bobSocket, "id").CombinedOutput()
	if err != nil {
		t.Fatalf("Signalator id: %v, %s", err, id)
	}
	inviteFile := filepath.Join(t.TempDir(), "invite")
	output, err := command(aliceSocket, "invite", strings.TrimSpace(string(id)), inviteFile).CombinedOutput()
	if err != nil {
		t.Fatalf("Signalator invite: %v, %s", err, output)
	}

	type process struct {
		cmd    *exec.Cmd
		input  io.WriteCloser
		output *bufio.Scanner
		status *bufio.Scanner
	}
	start := func(socket string, arguments ...string) process {
		t.Helper()
		cmd := command(socket, arguments...)
		input, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		output, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		status, err := cmd.StderrPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
		return process{cmd, input, bufio.NewScanner(output), bufio.NewScanner(status)}
	}
	waitLine := func(scanner *bufio.Scanner, fragment string) {
		t.Helper()
		var seen bytes.Buffer
		for scanner.Scan() {
			line := scanner.Text()
			if strings.Contains(line, fragment) {
				return
			}
			seen.WriteString(line + "\n")
		}
		t.Fatalf("Signalator never printed %q: %s (%v)", fragment, seen.String(), scanner.Err())
	}
	sender := start(aliceSocket, "listen", inviteFile)
	waitLine(sender.status, "Offer published")
	recipient := start(bobSocket, "join", inviteFile)
	waitLine(recipient.status, "Connected to")
	waitLine(sender.status, "Connected to")
	if _, err := io.WriteString(sender.input, "Hello from Signalator Alice\n"); err != nil {
		t.Fatal(err)
	}
	waitLine(recipient.output, "peer> Hello from Signalator Alice")
	if _, err := io.WriteString(recipient.input, "Hello from Signalator Bob\n"); err != nil {
		t.Fatal(err)
	}
	waitLine(sender.output, "peer> Hello from Signalator Bob")
	if _, err := io.WriteString(sender.input, "/quit\n"); err != nil {
		t.Fatal(err)
	}
	if err := sender.cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := recipient.cmd.Wait(); err != nil {
		t.Fatal(err)
	}

	ringer := start(aliceSocket, "ring", strings.TrimSpace(string(id)))
	waitLine(ringer.status, "Incoming call published")
	incomingOutput, err := command(bobSocket, "incoming").CombinedOutput()
	if err != nil {
		t.Fatalf("Signalator incoming: %v, %s", err, incomingOutput)
	}
	var incomingInvite string
	for _, line := range strings.Split(string(incomingOutput), "\n") {
		if strings.HasPrefix(line, "Invite: ") {
			incomingInvite = strings.TrimPrefix(line, "Invite: ")
			break
		}
	}
	if incomingInvite == "" {
		t.Fatalf("Signalator did not find the DHT inbox call: %s", incomingOutput)
	}
	incomingFile := filepath.Join(t.TempDir(), "incoming.invite")
	if err := os.WriteFile(incomingFile, []byte(incomingInvite+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	joiner := start(bobSocket, "join", incomingFile)
	waitLine(joiner.status, "Connected to")
	waitLine(ringer.status, "Connected to")
	if _, err := io.WriteString(ringer.input, "Hello through the DHT inbox\n"); err != nil {
		t.Fatal(err)
	}
	waitLine(joiner.output, "peer> Hello through the DHT inbox")
	if _, err := io.WriteString(ringer.input, "/quit\n"); err != nil {
		t.Fatal(err)
	}
	if err := ringer.cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := joiner.cmd.Wait(); err != nil {
		t.Fatal(err)
	}
}
