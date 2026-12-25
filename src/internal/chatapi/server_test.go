package chatapi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"testing"
	"time"
)

func TestRawSessionStreamsArbitraryBytes(t *testing.T) {
	for _, action := range []string{"primitive"} {
		t.Run(action, func(t *testing.T) { testRawSessionStreamsArbitraryBytes(t, action) })
	}
}
func testRawSessionStreamsArbitraryBytes(t *testing.T, action string) {
	localServer, localClient := net.Pipe()
	remoteServer, remoteClient := net.Pipe()
	defer localClient.Close()
	defer remoteClient.Close()

	backend := Backend{
		Ready: func() bool { return true },
		Primitive: func(context.Context, json.RawMessage) (net.Conn, json.RawMessage, error) {
			return remoteServer, json.RawMessage(`{"relay":"test"}`), nil
		},
	}
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		serveClient(context.Background(), localServer, backend)
	}()

	encoder := json.NewEncoder(localClient)
	decoder := json.NewDecoder(bufio.NewReader(localClient))
	if err := encoder.Encode(Request{Version: RawStreamVersion, Action: action, Contact: "recipient"}); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"waiting", "connected"} {
		var event Event
		if err := decoder.Decode(&event); err != nil {
			t.Fatal(err)
		}
		if event.Version != RawStreamVersion || event.Type != expected {
			t.Fatalf("event = %+v, want v%d %s", event, RawStreamVersion, expected)
		}
	}

	payload := make([]byte, MaxDataFrame)
	for index := range payload {
		payload[index] = byte(index * 29)
	}
	payload[0], payload[1], payload[2], payload[3] = 0x00, 0xff, '\n', 'a'
	if err := encoder.Encode(Request{
		Version: RawStreamVersion,
		Action:  "data",
		Data:    base64.RawURLEncoding.EncodeToString(payload),
	}); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(payload))
	remoteClient.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := io.ReadFull(remoteClient, got); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("remote bytes = %x, %v", got, err)
	}

	response := []byte{0xfe, 0x00, '\n', 'z'}
	go func() { _, _ = remoteClient.Write(response) }()
	var event Event
	if err := decoder.Decode(&event); err != nil {
		t.Fatal(err)
	}
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(event.Data)
	if err != nil || event.Type != "data" || !bytes.Equal(decoded, response) {
		t.Fatalf("stream event = %+v, decoded %x, error %v", event, decoded, err)
	}

	localClient.Close()
	select {
	case <-serverDone:
	case <-time.After(time.Second):
		t.Fatal("raw API session did not stop after client close")
	}
}
