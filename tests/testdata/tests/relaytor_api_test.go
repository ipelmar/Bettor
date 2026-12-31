//go:build !nodht

package tests

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"bettor/src/internal/node"
)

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
	go func() { done <- relay.ServeCircuitAPI(ctx, listener) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return socket
}

func TestRoutorCLIOverRelaytor(t *testing.T) {
	binary := os.Getenv("BETTOR_TEST_ROUTor")
	if binary == "" {
		t.Skip("set BETTOR_TEST_ROUTor to the Routor binary")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	alice, bob, _, _ := relaytorTestNetwork(t, ctx)
	aliceSocket := startChatTestSocket(t, ctx, alice)
	bobSocket := startChatTestSocket(t, ctx, bob)
	dataPerEndpoint := map[string]string{aliceSocket: t.TempDir(), bobSocket: t.TempDir()}
	command := func(socket string, args ...string) *exec.Cmd {
		return exec.CommandContext(ctx, binary, append([]string{"-socket", socket, "-data", dataPerEndpoint[socket]}, args...)...)
	}
	id, err := command(bobSocket, "id").CombinedOutput()
	if err != nil {
		t.Fatalf("Routor id: %v, %s", err, id)
	}
	inviteFile := filepath.Join(t.TempDir(), "invite")
	output, err := command(aliceSocket, "invite", strings.TrimSpace(string(id)), inviteFile).CombinedOutput()
	if err != nil {
		t.Fatalf("Routor invite: %v, %s", err, output)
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
		t.Fatalf("Routor never printed %q: %s (%v)", fragment, seen.String(), scanner.Err())
	}
	waitExit := func(s process) {
		t.Helper()
		var diagnostics strings.Builder
		for s.status.Scan() {
			diagnostics.WriteString(s.status.Text() + "\n")
		}
		if err := s.cmd.Wait(); err != nil {
			t.Fatalf("Routor exited with %v: %s", err, diagnostics.String())
		}
	}
	checkClosed := func(socket string) {
		t.Helper()
		path := filepath.Join(dataPerEndpoint[socket], "active-chat.relaytor")
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("local /quit left checkpoint at %s: %v", path, err)
		}
	}
	sender := start(aliceSocket, "listen", inviteFile)
	waitLine(sender.status, "Preparing encrypted receive routes")
	recipient := start(bobSocket, "join", inviteFile)
	waitLine(recipient.status, "Connected to")
	waitLine(sender.status, "Connected to")
	if _, err := io.WriteString(sender.input, "invalid\tmessage\nHello from Routor Alice\n"); err != nil {
		t.Fatal(err)
	}
	waitLine(recipient.output, "peer> Hello from Routor Alice")
	if _, err := io.WriteString(recipient.input, "Hello from Routor Bob\n"); err != nil {
		t.Fatal(err)
	}
	waitLine(sender.output, "peer> Hello from Routor Bob")
	if _, err := io.WriteString(sender.input, "/quit\n"); err != nil {
		t.Fatal(err)
	}
	waitExit(sender)
	waitExit(recipient)
	checkClosed(aliceSocket)

	ringer := start(aliceSocket, "ring", strings.TrimSpace(string(id)))
	waitLine(ringer.status, "Incoming call published")
	incomingOutput, err := command(bobSocket, "incoming").CombinedOutput()
	if err != nil {
		t.Fatalf("Routor incoming: %v, %s", err, incomingOutput)
	}
	var incomingInvite string
	for _, line := range strings.Split(string(incomingOutput), "\n") {
		if strings.HasPrefix(line, "Invite: ") {
			incomingInvite = strings.TrimPrefix(line, "Invite: ")
			break
		}
	}
	if incomingInvite == "" {
		t.Fatalf("Routor did not find the DHT inbox call: %s", incomingOutput)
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
	waitExit(ringer)
	waitExit(joiner)
	checkClosed(aliceSocket)
	output, err = command(bobSocket, "incoming").CombinedOutput()
	if err != nil || strings.TrimSpace(string(output)) != "No incoming calls." {
		t.Fatalf("ended call reappeared in the inbox: %v, %s", err, output)
	}
	output, err = command(bobSocket, "join", incomingFile).CombinedOutput()
	if err == nil || !strings.Contains(string(output), "invitation was already handled") {
		t.Fatalf("a used invite could be joined again: %v, %s", err, output)
	}
}
