package tests

import (
	"bettor/src/internal/chain"
	"bettor/src/internal/node"
	"bettor/src/internal/randomx"

	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"testing"
	"time"

	lc "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	mocknet "github.com/libp2p/go-libp2p/p2p/net/mock"
	ma "github.com/multiformats/go-multiaddr"
)

// A deterministic test double exercises protocol logic without a native VM.
func testHash(seed, input []byte) ([32]byte, error) {
	h := sha256.New()
	h.Write(seed)
	h.Write(input)
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out, nil
}

func testNode(t *testing.T, mesh mocknet.Mocknet, e chain.WorkAnchor, service string) (*node.RelayNode, *node.RelayIdentityRound) {
	t.Helper()
	return testNodeWithWork(t, mesh, e, service, testHash)
}
func testNodeWithWork(t *testing.T, mesh mocknet.Mocknet, e chain.WorkAnchor, service string, hash randomx.HashFunction) (*node.RelayNode, *node.RelayIdentityRound) {
	t.Helper()
	return testNodeWithDial(t, mesh, e, service, hash, servePing(service))
}
func testNodeWithDial(t *testing.T, mesh mocknet.Mocknet, e chain.WorkAnchor, service string, hash randomx.HashFunction, dial func(context.Context, string, string) (net.Conn, error)) (*node.RelayNode, *node.RelayIdentityRound) {
	t.Helper()
	return testNodeWithConfig(t, mesh, e, hash, func(config *node.Config) {
		config.Service = service
		config.Dial = dial
	})
}

func testNodeWithConfig(t *testing.T, mesh mocknet.Mocknet, e chain.WorkAnchor, hash randomx.HashFunction, configure func(*node.Config)) (*node.RelayNode, *node.RelayIdentityRound) {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	priv, _, err := lc.KeyPairFromStdKey(&key)
	if err != nil {
		t.Fatal(err)
	}
	h, err := mesh.AddPeer(priv, ma.StringCast(fmt.Sprintf("/ip4/127.0.0.1/tcp/%d", 4000+len(mesh.Peers()))))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	cert, err := node.CreateTransportCertificate(key)
	if err != nil {
		t.Fatal(err)
	}
	config := node.Config{Host: h, Certificate: cert}
	configure(&config)
	n := node.New(config)
	ticket, err := node.MineRelayTicket(context.Background(), e, node.WorkTicket{Peer: h.ID(), Addr: h.Addrs()[0].String(), Service: config.Service != ""}, priv, hash)
	if err != nil {
		t.Fatal(err)
	}
	round := node.NewIdentityRound(context.Background(), e, hash, ticket)
	t.Cleanup(round.Cancel)
	n.PublishIdentity(round)
	n.SetStreamHandlers(true)
	return n, round
}
func easyEpoch() chain.WorkAnchor {
	var e chain.WorkAnchor
	for i := range e.Target {
		e.Target[i] = 255
	}
	return e
}
func TestVerifiedDiscoveryAndSOCKSCircuit(t *testing.T) {
	mesh := mocknet.New()
	t.Cleanup(func() { mesh.Close() })
	e := easyEpoch()
	e.Height = 30
	e.Anchor[0] = 30
	client, cr := testNode(t, mesh, e, "")
	_, first := testNode(t, mesh, e, "")
	middle, mr := testNode(t, mesh, e, "")
	old := e
	old.Height = 1
	old.Anchor[0] = 1
	_, exit := testNode(t, mesh, old, "127.0.0.1:80")
	for _, r := range []*node.RelayIdentityRound{cr, first, mr, exit} {
		r.RefreshAnchorWindow([]chain.WorkAnchor{old, e})
	}
	if err := mesh.LinkAll(); err != nil {
		t.Fatal(err)
	}
	for _, r := range []*node.RelayIdentityRound{first, exit} {
		if err := middle.QueryRelayPeers(mr, node.TicketPeerAddress(r.Ticket()), mr.Ticket().RoutingID()); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.QueryRelayPeers(cr, node.TicketPeerAddress(mr.Ticket()), cr.Ticket().RoutingID()); err != nil {
		t.Fatal(err)
	}
	if len(cr.ClosestRelayTickets(cr.Ticket().RoutingID())) != 3 {
		t.Fatal("missing referrals")
	}
	for _, hops := range []int{1, 2, 3} {
		if err := client.SetCircuitHopCount(hops); err != nil {
			t.Fatal(err)
		}
		exerciseSOCKS(t, client, true)
	}
	client.SetCircuitHopCount(4)
	exerciseSOCKS(t, client, false)
	client.SetCircuitHopCount(3)
	cr.RefreshAnchorWindow([]chain.WorkAnchor{e})
	if cr.VerifiedPeerCount() != 2 {
		t.Fatal("expired exit still in routing table")
	}
	exerciseSOCKS(t, client, false)
}

func exerciseSOCKS(t *testing.T, client *node.RelayNode, wantSuccess bool) {
	t.Helper()
	a, b := net.Pipe()
	defer a.Close()
	go client.ServeSOCKS(context.Background(), b)
	a.SetDeadline(time.Now().Add(15 * time.Second))
	check := func(want string) {
		t.Helper()
		buf := make([]byte, len(want))
		_, err := io.ReadFull(a, buf)
		if err != nil || string(buf) != want {
			t.Fatalf("got %x expected %x, err %v", buf, want, err)
		}
	}
	a.Write([]byte{5, 1, 0})
	check("\x05\x00")
	dest := "service.bettor"
	request := append([]byte{5, 1, 0, 3, byte(len(dest))}, dest...)
	a.Write(binary.BigEndian.AppendUint16(request, 80))
	if !wantSuccess {
		check("\x05\x01\x00\x01\x00\x00\x00\x00\x00\x00")
		return
	}
	check("\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00")
	a.Write([]byte("ping"))
	check("pong")
}
func TestAdmission(t *testing.T) {
	mesh := mocknet.New()
	t.Cleanup(func() { mesh.Close() })
	e := easyEpoch()
	_, r := testNode(t, mesh, e, "")
	_, other := testNode(t, mesh, e, "")
	for _, change := range []func(*node.WorkTicket){func(v *node.WorkTicket) { v.Nonce++ }, func(v *node.WorkTicket) { v.Exit = true }, func(v *node.WorkTicket) { v.Addr += "/ws" }, func(v *node.WorkTicket) { v.Anchor[0]++ }, func(v *node.WorkTicket) { v.Work[0]++ }, func(v *node.WorkTicket) { v.Peer = r.Ticket().Peer }, func(v *node.WorkTicket) { v.Proof = "" }} {
		bad := other.Ticket()
		change(&bad)
		if r.AdmitVerifiedRelay(bad) == nil {
			t.Fatalf("admitted altered ticket %v", bad)
		}
	}
	if r.VerifiedPeerCount() != 0 {
		t.Fatal("unverified insertion")
	}
	if err := r.AdmitVerifiedRelay(other.Ticket()); err != nil {
		t.Fatal(err)
	}
	r.Cancel()
	if r.AdmitVerifiedRelay(other.Ticket()) == nil {
		t.Fatal("accepted expired cached ticket")
	}
}
func TestWrongHopKey(t *testing.T) {
	mesh := mocknet.New()
	t.Cleanup(func() { mesh.Close() })
	e := easyEpoch()
	_, unrelatedKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := node.CreateTransportCertificate(unrelatedKey)
	if err != nil {
		t.Fatal(err)
	}
	_, wrong := testNode(t, mesh, e, "")
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	a.SetDeadline(time.Now().Add(time.Second))
	b.SetDeadline(time.Now().Add(time.Second))
	go func() {
		tls.Server(b, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}).Handshake()
	}()
	if _, err := node.OpenAuthenticatedTLSLayer(context.Background(), a, wrong.Ticket()); err == nil {
		t.Fatal("accepted wrong relay")
	}
}

func TestNativeRandomX(t *testing.T) {
	if os.Getenv("BETTOR_TEST_RANDOMX") == "" {
		t.Skip("set BETTOR_TEST_RANDOMX=1 with librandomx installed")
	}
	if _, err := randomx.Open(); err != nil {
		t.Fatal(err)
	}
}

func TestNearestFiftyAndPath(t *testing.T) {
	var all []node.WorkTicket
	for i := 0; i < 90; i++ {
		all = append(all, node.WorkTicket{Proof: fmt.Sprintf("%0192x", i), Peer: peer.ID(fmt.Sprintf("relay%d", i)), Exit: true})
	}
	target := all[80].RoutingID()
	candidates := append([]node.WorkTicket(nil), all...)
	near := node.NearestRelayTickets(candidates, target)
	if len(near) != 50 || near[0] != all[80] {
		t.Fatal("nearest lookup returned wrong peers")
	}
	for index := range all {
		if candidates[index] != all[index] {
			t.Fatal("nearest lookup modified the larger candidate set")
		}
	}
	last := node.XorDistance(near[len(near)-1].RoutingID(), target)
	for _, candidate := range all {
		distance := node.XorDistance(candidate.RoutingID(), target)
		if bytes.Compare(distance[:], last[:]) < 0 {
			inTop := false
			for _, ticket := range near {
				inTop = inTop || ticket == candidate
			}
			if !inTop {
				t.Fatal("closer ticket was excluded")
			}
		}
	}
	for i := 1; i < len(near); i++ {
		a := node.XorDistance(near[i-1].RoutingID(), target)
		b := node.XorDistance(near[i].RoutingID(), target)
		if bytes.Compare(a[:], b[:]) > 0 {
			t.Fatal("incorrect XOR order")
		}
	}
	path, err := node.SelectCircuitPath(near, false, 3)
	if err != nil || path[0] == path[1] || path[0] == path[2] || path[1] == path[2] {
		t.Fatal("invalid path", err)
	}
	if _, err := node.SelectCircuitPath(near, true, 3); err == nil {
		t.Fatal("selected an exit without the requested service")
	}
}

func TestWindowAdmissionAndExpiry(t *testing.T) {
	mesh := mocknet.New()
	defer mesh.Close()
	latest := easyEpoch()
	latest.Height = 99
	latest.Anchor[0] = 99
	oldest := latest
	oldest.Height = 70
	oldest.Anchor[0] = 70
	_, local := testNode(t, mesh, latest, "")
	_, remote := testNode(t, mesh, oldest, "")
	if !local.RefreshAnchorWindow([]chain.WorkAnchor{oldest, latest}) {
		t.Fatal("local identity expired early")
	}
	if err := local.AdmitVerifiedRelay(remote.Ticket()); err != nil {
		t.Fatal(err)
	}
	local.RefreshAnchorWindow([]chain.WorkAnchor{latest})
	if local.VerifiedPeerCount() != 0 || local.AdmitVerifiedRelay(remote.Ticket()) == nil {
		t.Fatal("accepted expired ticket")
	}
}

func servePing(service string) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != service {
			return nil, fmt.Errorf("wrong service %s", addr)
		}
		c, s := net.Pipe()
		go func() {
			defer s.Close()
			b := make([]byte, 4)
			if _, err := io.ReadFull(s, b); err == nil && string(b) == "ping" {
				s.Write([]byte("pong"))
			}
		}()
		return c, nil
	}
}
