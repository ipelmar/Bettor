//go:build !nodht

package tests

import (
	"bufio"
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestStorTorBlockTransferUsesRelaytorOverSimulatedBettorNetwork(t *testing.T) {
	projectDirectory := os.Getenv("BETTOR_TEST_STORTOR_DIR")
	if projectDirectory == "" {
		t.Skip("set BETTOR_TEST_STORTOR_DIR to the StorTor checkout")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	binary := filepath.Join(t.TempDir(), "stortor")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./src/cmd/stortor")
	build.Dir = projectDirectory
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build StorTor: %v\n%s", err, output)
	}

	alice, bob, _, directories := relaytorTestNetwork(t, ctx)
	aliceSocket, bobSocket := startChatTestSocket(t, ctx, alice), startChatTestSocket(t, ctx, bob)
	root := t.TempDir()
	aliceData, bobData := filepath.Join(root, "alice"), filepath.Join(root, "bob")
	inputPath := filepath.Join(root, "payload.bin")
	payload := make([]byte, 300*1024+517)
	for index := range payload {
		payload[index] = byte(index*29 + 11)
	}
	if err := os.WriteFile(inputPath, payload, 0600); err != nil {
		t.Fatal(err)
	}
	command := func(socket, data string, arguments ...string) *exec.Cmd {
		return exec.CommandContext(ctx, binary, append([]string{"-socket", socket, "-data", data}, arguments...)...)
	}
	addOutput, err := command(aliceSocket, aliceData, "add", inputPath).CombinedOutput()
	if err != nil {
		t.Fatalf("add block: %v\n%s", err, addOutput)
	}
	cid := strings.TrimSpace(string(addOutput))
	statusOutput, err := command(aliceSocket, aliceData, "status").CombinedOutput()
	if err != nil {
		t.Fatalf("Alice status: %v\n%s", err, statusOutput)
	}
	var alicePeerID string
	for _, line := range strings.Split(string(statusOutput), "\n") {
		if strings.HasPrefix(line, "Bettor peer ID: ") {
			alicePeerID = strings.TrimSpace(strings.TrimPrefix(line, "Bettor peer ID: "))
		}
	}
	if cid == "" || alicePeerID == "" {
		t.Fatalf("missing CID or Bettor peer ID; status=%q add=%q", statusOutput, addOutput)
	}

	serve := command(aliceSocket, aliceData, "serve")
	serveOutput, err := serve.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	serveErrors, err := serve.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := serve.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = serve.Process.Kill()
		_ = serve.Wait()
	})
	ready := make(chan string, 1)
	errorLines := make(chan string, 100)
	go func() {
		scanner := bufio.NewScanner(serveErrors)
		for scanner.Scan() {
			errorLines <- scanner.Text()
		}
	}()
	go func() {
		scanner := bufio.NewScanner(serveOutput)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.Contains(line, "Serving Bettor peer ") {
				ready <- line
				return
			}
		}
		ready <- "provider service exited before becoming ready"
	}()
	select {
	case line := <-ready:
		if !strings.Contains(line, alicePeerID) {
			t.Fatalf("unexpected provider readiness line %q", line)
		}
	case <-ctx.Done():
		t.Fatalf("provider service did not become ready: %v", ctx.Err())
	}
	bobStatus, err := command(bobSocket, bobData, "status").CombinedOutput()
	if err != nil {
		t.Fatalf("Bob status: %v\n%s", err, bobStatus)
	}
	var bobPeerID string
	for _, line := range strings.Split(string(bobStatus), "\n") {
		if strings.HasPrefix(line, "Bettor peer ID: ") {
			bobPeerID = strings.TrimSpace(strings.TrimPrefix(line, "Bettor peer ID: "))
		}
	}
	if bobPeerID == "" {
		t.Fatalf("Bob Bettor peer ID missing from status: %q", bobStatus)
	}
	bobServe := command(bobSocket, bobData, "serve", "--accept-replication", "--max-replica-bytes", "1048576")
	bobServeOutput, err := bobServe.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	bobServeErrors, err := bobServe.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := bobServe.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = bobServe.Process.Kill()
		_ = bobServe.Wait()
	})
	bobReady := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(bobServeErrors)
		for scanner.Scan() {
			errorLines <- scanner.Text()
		}
	}()
	go func() {
		scanner := bufio.NewScanner(bobServeOutput)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.Contains(line, "Serving Bettor peer ") {
				bobReady <- line
				return
			}
		}
		bobReady <- "replica service exited before becoming ready"
	}()
	select {
	case line := <-bobReady:
		if !strings.Contains(line, bobPeerID) || !strings.Contains(line, "accepted: true") {
			t.Fatalf("unexpected replica service readiness line %q", line)
		}
	case <-ctx.Done():
		t.Fatalf("replica service did not become ready: %v", ctx.Err())
	}
	replicationOutput, err := command(aliceSocket, aliceData, "replicate", cid, bobPeerID).CombinedOutput()
	if err != nil {
		var reported []string
		for len(errorLines) != 0 {
			reported = append(reported, <-errorLines)
		}
		t.Fatalf("replicate through Relaytor: %v\n%s\nprovider service errors: %s", err, replicationOutput, strings.Join(reported, " | "))
	}
	bobPins, err := command(bobSocket, bobData, "pins").CombinedOutput()
	if err != nil || !strings.Contains(string(bobPins), cid) {
		t.Fatalf("replica was not pinned at Bob: %v\n%s", err, bobPins)
	}
	replicaStatus, err := command(aliceSocket, aliceData, "replicas", cid).CombinedOutput()
	if err != nil || !strings.Contains(string(replicaStatus), bobPeerID) || !strings.Contains(string(replicaStatus), "pinned") {
		t.Fatalf("replica status did not confirm Bob's pin: %v\n%s", err, replicaStatus)
	}

	publicationOutput, err := command(aliceSocket, aliceData, "name", "publish", cid).CombinedOutput()
	if err != nil {
		t.Fatalf("IPNS publication: %v %s", err, publicationOutput)
	}
	publishedName := strings.TrimSpace(string(publicationOutput))
	resolutionOutput, err := command(bobSocket, bobData, "name", "resolve", publishedName, alicePeerID).CombinedOutput()
	if err != nil || strings.TrimSpace(string(resolutionOutput)) != "/ipfs/"+cid {
		t.Fatalf("IPNS resolution: %v %s", err, resolutionOutput)
	}
	getOutput, err := command(bobSocket, bobData, "get", cid, alicePeerID).CombinedOutput()
	if err != nil {
		var reported []string
		for len(errorLines) != 0 {
			reported = append(reported, <-errorLines)
		}
		t.Fatalf("fetch through Relaytor: %v\n%s\nprovider service errors: %s\nobserved DHT writes=%d reads=%d", err, getOutput, strings.Join(reported, " | "), directories[0].writes.Load()+directories[1].writes.Load(), directories[0].reads.Load()+directories[1].reads.Load())
	}
	catOutput, err := command(bobSocket, bobData, "cat", cid).CombinedOutput()
	if err != nil || !bytes.Equal(catOutput, payload) {
		t.Fatalf("fetched bytes mismatch: err=%v got %d bytes, want %d", err, len(catOutput), len(payload))
	}
	if directories[0].writes.Load()+directories[1].writes.Load() == 0 || directories[0].reads.Load()+directories[1].reads.Load() == 0 {
		t.Fatal("provider lookup or announcement did not use terminal-relay DHT operations")
	}
}
