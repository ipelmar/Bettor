package circuitapi

import (
	"context"
	"encoding/json"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestConfiguredCircuitLimitKeepsStatusReachable(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "api.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	const capacity = 24
	go func() {
		done <- Serve(ctx, listener, Backend{CircuitLimit: capacity, Ready: func() bool { return true }, Primitive: func(context.Context, json.RawMessage) (net.Conn, json.RawMessage, error) {
			near, far := net.Pipe()
			go func() { <-ctx.Done(); far.Close() }()
			return near, json.RawMessage("{}"), nil
		}})
	}()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	dial := func(action string) (net.Conn, *json.Decoder) {
		connection, err := net.Dial("unix", socket)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { connection.Close() })
		_ = connection.SetDeadline(time.Now().Add(5 * time.Second))
		if err := json.NewEncoder(connection).Encode(Request{Version: Version, Action: action}); err != nil {
			t.Fatal(err)
		}
		return connection, json.NewDecoder(connection)
	}
	decode := func(decoder *json.Decoder) Event {
		var event Event
		if err := decoder.Decode(&event); err != nil {
			t.Fatal(err)
		}
		return event
	}
	var first net.Conn
	for index := range capacity {
		connection, decoder := dial("primitive")
		if index == 0 {
			first = connection
		}
		if event := decode(decoder); event.Type != "waiting" {
			t.Fatalf("circuit %d: %+v", index, event)
		}
		if event := decode(decoder); event.Type != "connected" {
			t.Fatalf("circuit %d: %+v", index, event)
		}
	}
	_, overflow := dial("primitive")
	if event := decode(overflow); event.Type != "error" || !strings.Contains(event.Text, "circuit limit") {
		t.Fatal(event)
	}
	_, status := dial("status")
	if event := decode(status); event.Type != "status" || !event.Ready {
		t.Fatal(event)
	}
	_ = first.Close()
	deadline := time.Now().Add(time.Second)
	for {
		connection, decoder := dial("primitive")
		if decode(decoder).Type == "waiting" {
			if event := decode(decoder); event.Type != "connected" {
				t.Fatal(event)
			}
			break
		}
		connection.Close()
		if time.Now().After(deadline) {
			t.Fatal("closed circuit did not release capacity")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
