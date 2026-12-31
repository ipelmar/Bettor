package node

import (
	"io"
	"net"
	"testing"
	"time"
)

func TestSOCKSRejectsInvalidRequestsWithReply(t *testing.T) {
	for _, test := range []struct {
		name    string
		request []byte
		code    byte
	}{
		{"unsupported command", []byte{5, 2, 0, 1}, 7},
		{"unsupported address", []byte{5, 1, 0, 9}, 8},
		{"empty domain", []byte{5, 1, 0, 3, 0}, 8},
		{"zero port", []byte{5, 1, 0, 1, 127, 0, 0, 1, 0, 0}, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			_ = client.SetDeadline(time.Now().Add(time.Second))
			go func() { defer server.Close(); _, _ = readSOCKSDestination(server) }()
			if _, err := client.Write([]byte{5, 1, 0}); err != nil {
				t.Fatal(err)
			}
			var auth [2]byte
			if _, err := io.ReadFull(client, auth[:]); err != nil {
				t.Fatal(err)
			}
			if _, err := client.Write(test.request); err != nil {
				t.Fatal(err)
			}
			var reply [10]byte
			if _, err := io.ReadFull(client, reply[:]); err != nil || reply[1] != test.code {
				t.Fatalf("reply=%x error=%v", reply, err)
			}
		})
	}
}
