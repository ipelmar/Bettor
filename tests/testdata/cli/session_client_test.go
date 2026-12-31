package cli

import (
	"bettor/src/internal/control"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDashboardPreservesFileAtControlSocketPath(t *testing.T) {
	root := t.TempDir()
	directory := filepath.Join(root, "control")
	if err := os.Mkdir(directory, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, "node.sock")
	if err := os.WriteFile(path, []byte("keep me"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := attachToBackgroundNode(root, false); err == nil {
		t.Fatal("expected occupied socket error")
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "keep me" {
		t.Fatalf("control path was modified: %q, %v", data, err)
	}
}

func TestControlRequestCancellationInterruptsUnresponsiveNode(t *testing.T) {
	client, worker := net.Pipe()
	defer worker.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	received := make(chan struct{})
	go func() {
		var request control.Request
		if json.NewDecoder(worker).Decode(&request) == nil {
			close(received)
		}
	}()
	dashboard := console{ctx: ctx, connection: client, client: control.NewClient(client)}
	result := make(chan error, 1)
	go func() { result <- dashboard.request("status", 0) }()
	select {
	case <-received:
	case <-time.After(time.Second):
		t.Fatal("request did not reach worker")
	}
	cancel()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("unresponsive worker returned success")
		}
	case <-time.After(time.Second):
		t.Fatal("request remained blocked after cancellation")
	}
}
