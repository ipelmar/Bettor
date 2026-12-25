package tests

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"net"
	"testing"
	"time"

	"bettor/src/internal/node"
	"bettor/src/internal/relaytor"
)

func newContactKey(t *testing.T) ed25519.PrivateKey {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestRelaytorOfferProtection(t *testing.T) {
	sender, recipient := newContactKey(t), newContactKey(t)
	invite, err := relaytor.NewInvite(relaytor.ContactForKey(sender), relaytor.ContactForKey(recipient))
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := relaytor.ParseInvite(invite.Encode())
	if err != nil || decoded.Mailbox() != invite.Mailbox() {
		t.Fatalf("invite roundtrip: %v", err)
	}
	now := time.Now()
	plaintext := []byte("private destination and meeting handle")
	record, err := invite.SealOffer(plaintext, now)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(record, plaintext) || bytes.Contains(record, invite.Sender[:]) ||
		bytes.Contains(record, invite.Recipient[:]) {
		t.Fatal("DHT record exposes offer or contact identity")
	}
	value, err := decoded.OpenOffer(record, now)
	if err != nil || !bytes.Equal(value, plaintext) {
		t.Fatalf("open offer: %q, %v", value, err)
	}

	otherInvite, err := relaytor.NewInvite(invite.Sender, invite.Recipient)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = otherInvite.OpenOffer(record, now); err == nil {
		t.Fatal("an unrelated invite opened the offer")
	}
	if _, err := invite.OpenOffer(record, now.Add(relaytor.OfferLifetime)); err == nil {
		t.Fatal("opened an expired offer")
	}
	tampered := bytes.Clone(record)
	tampered[len(tampered)/2] ^= 1
	if _, err := invite.OpenOffer(tampered, now); err == nil {
		t.Fatal("opened a tampered offer")
	}
	newerRecord, err := invite.SealOffer([]byte("replacement"), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	index, err := (relaytor.Validator{}).Select(invite.Mailbox(), [][]byte{tampered, newerRecord, record})
	if err != nil || index != 1 {
		t.Fatalf("selected stale or invalid record: %d, %v", index, err)
	}
}

func TestRelaytorIncomingInboxProtectsCallInvite(t *testing.T) {
	sender, recipient, stranger := newContactKey(t), newContactKey(t), newContactKey(t)
	senderID, recipientID := relaytor.ContactForKey(sender), relaytor.ContactForKey(recipient)
	invite, err := relaytor.NewInvite(senderID, recipientID)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	record, err := relaytor.SealIncomingCall(invite, sender, now)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(record, []byte(invite.Encode())) {
		t.Fatal("inbox record exposes the private call invite")
	}
	mailbox := relaytor.InboxMailbox(recipientID)
	if !relaytor.IsInboxMailbox(mailbox) {
		t.Fatal("inbox mailbox did not validate")
	}
	if err := (relaytor.InboxValidator{}).Validate(mailbox, record); err != nil {
		t.Fatalf("valid inbox record rejected: %v", err)
	}
	opened, err := relaytor.OpenIncomingCall(recipient, record, now)
	if err != nil || opened.Encode() != invite.Encode() {
		t.Fatalf("recipient could not open incoming call: %v", err)
	}
	if _, err := relaytor.OpenIncomingCall(stranger, record, now); err == nil {
		t.Fatal("unrelated contact opened incoming call")
	}
	tampered := bytes.Clone(record)
	tampered[len(tampered)/2] ^= 1
	if err := (relaytor.InboxValidator{}).Validate(mailbox, tampered); err == nil {
		t.Fatal("accepted a tampered inbox record")
	}
}

func TestRelaytorMutualAuthenticationRejectsWrongContact(t *testing.T) {
	sender, recipient, wrong := newContactKey(t), newContactKey(t), newContactKey(t)
	invite, err := relaytor.NewInvite(relaytor.ContactForKey(sender), relaytor.ContactForKey(recipient))
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name           string
		server, client ed25519.PrivateKey
	}{
		{"wrong recipient", sender, wrong},
		{"wrong sender", wrong, recipient},
	} {
		t.Run(test.name, func(t *testing.T) {
			serverCertificate, err := node.CreateTransportCertificate(test.server)
			if err != nil {
				t.Fatal(err)
			}
			clientCertificate, err := node.CreateTransportCertificate(test.client)
			if err != nil {
				t.Fatal(err)
			}
			a, b := net.Pipe()
			defer a.Close()
			defer b.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			serverError := make(chan error, 1)
			go func() {
				defer a.Close()
				_, err := invite.Authenticate(ctx, a, serverCertificate, true)
				serverError <- err
			}()
			_, clientError := invite.Authenticate(ctx, b, clientCertificate, false)
			b.Close()
			if clientError == nil || <-serverError == nil {
				t.Fatal("mutual TLS succeeded with the wrong contact key")
			}
		})
	}
}
