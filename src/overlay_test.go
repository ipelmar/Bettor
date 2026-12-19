package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	lc "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/network"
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

func testNode(t *testing.T, mesh mocknet.Mocknet, e epoch, service string) (*node, *round) {
	t.Helper()
	return testNodeWithWork(t, mesh, e, service, testHash)
}
func testNodeWithWork(t *testing.T, mesh mocknet.Mocknet, e epoch, service string, hash workHash) (*node, *round) {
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
	cert, err := certificate(key)
	if err != nil {
		t.Fatal(err)
	}
	n := &node{host: h, cert: cert, service: service, slots: make(chan struct{}, 16)}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	r := &round{Context: ctx, cancel: cancel, e: e, hash: hash, peers: map[peer.ID]ticket{}}
	r.self, err = mine(ctx, e, ticket{Peer: h.ID(), Addr: h.Addrs()[0].String(), Service: service != ""}, priv, hash)
	if err != nil {
		t.Fatal(err)
	}
	n.active.Store(r)
	h.SetStreamHandler(lookupProtocol, func(s network.Stream) { n.handle(s, n.lookup) })
	h.SetStreamHandler(relayProtocol, func(s network.Stream) { n.handle(s, n.relay) })
	return n, r
}
func easyEpoch() epoch {
	var e epoch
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
	out, exit := testNode(t, mesh, old, "127.0.0.1:80")
	for _, r := range []*round{cr, first, mr, exit} {
		r.refresh([]epoch{old, e})
	}
	servePing(out)
	if err := mesh.LinkAll(); err != nil {
		t.Fatal(err)
	}
	for _, r := range []*round{first, exit} {
		if err := middle.query(mr, address(r.self), mr.self.id()); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.query(cr, address(mr.self), cr.self.id()); err != nil {
		t.Fatal(err)
	}
	if len(cr.closest(cr.self.id())) != 3 {
		t.Fatal("missing referrals")
	}
	for _, hops := range []int{1, 2, 3} {
		if err := client.setHops(hops); err != nil {
			t.Fatal(err)
		}
		exerciseSOCKS(t, client, true)
	}
	client.setHops(4)
	exerciseSOCKS(t, client, false)
	client.setHops(3)
	cr.refresh([]epoch{e})
	if cr.count() != 2 {
		t.Fatal("expired exit still in routing table")
	}
	exerciseSOCKS(t, client, false)
}

func exerciseSOCKS(t *testing.T, client *node, wantSuccess bool) {
	t.Helper()
	a, b := net.Pipe()
	defer a.Close()
	go client.socks(b)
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
	for _, change := range []func(*ticket){func(v *ticket) { v.Nonce++ }, func(v *ticket) { v.Exit = true }, func(v *ticket) { v.Addr += "/ws" }, func(v *ticket) { v.Anchor[0]++ }, func(v *ticket) { v.Work[0]++ }, func(v *ticket) { v.Peer = r.self.Peer }, func(v *ticket) { v.Proof = "" }} {
		bad := other.self
		change(&bad)
		if r.admit(bad) == nil {
			t.Fatalf("admitted altered ticket %v", bad)
		}
	}
	if len(r.peers) != 0 {
		t.Fatal("unverified insertion")
	}
	if err := r.admit(other.self); err != nil {
		t.Fatal(err)
	}
	r.cancel()
	if r.admit(other.self) == nil {
		t.Fatal("accepted expired cached ticket")
	}
}
func TestWrongHopKey(t *testing.T) {
	mesh := mocknet.New()
	t.Cleanup(func() { mesh.Close() })
	e := easyEpoch()
	n, _ := testNode(t, mesh, e, "")
	_, wrong := testNode(t, mesh, e, "")
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	a.SetDeadline(time.Now().Add(time.Second))
	b.SetDeadline(time.Now().Add(time.Second))
	go func() {
		tls.Server(b, &tls.Config{Certificates: []tls.Certificate{n.cert}, MinVersion: tls.VersionTLS13}).Handshake()
	}()
	if _, err := clientLayer(context.Background(), a, wrong.self); err == nil {
		t.Fatal("accepted wrong relay")
	}
}

type testTransport func(*http.Request) (*http.Response, error)

func (f testTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestHeaderSelection(t *testing.T) {
	var heights []uint64
	previous := http.DefaultClient
	defer func() { http.DefaultClient = previous }()
	http.DefaultClient = &http.Client{Transport: testTransport(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		var q struct {
			Method string
			Params struct{ Height uint64 }
		}
		json.NewDecoder(r.Body).Decode(&q)
		result := map[string]any{"status": "OK"}
		if q.Method == "get_info" {
			result["height"] = 4207
			result["mainnet"] = true
			result["synchronized"] = true
		} else if q.Method == "get_block_headers_range" {
			var headers []any
			for h := 4177; h <= 4206; h++ {
				headers = append(headers, map[string]any{"height": h, "hash": fmt.Sprintf("%064x", h), "wide_difficulty": "0xbebc200"})
			}
			result["headers"] = headers
		} else {
			h := q.Params.Height
			heights = append(heights, h)
			result["block_header"] = map[string]any{"height": h, "hash": fmt.Sprintf("%064x", h), "wide_difficulty": "0xbebc200"}
		}
		json.NewEncoder(w).Encode(map[string]any{"result": result})
		return w.Result(), nil
	})}
	window, err := (headerReader{http.DefaultClient}).currentWindow(context.Background(), "http://monero.test/json_rpc")
	if err != nil {
		t.Fatal(err)
	}
	e := window[len(window)-1]
	if window[0].Height != 4177 || e.Height != 4206 || len(heights) != 1 || heights[0] != 4096 || e.Target[0] != 0 || e.Target[1] != 1 || e.Target[2] != 23 {
		t.Fatalf("unexpected epoch %v, headers %v", e, heights)
	}
	var h [32]byte
	h[31] = 128
	if meets(h, e.Target) {
		t.Fatal("accepted insufficient work")
	}
	h[31] = 0
	if !meets(h, e.Target) {
		t.Fatal("rejected valid work")
	}
}
func TestNativeRandomX(t *testing.T) {
	if os.Getenv("BETTOR_TEST_RANDOMX") == "" {
		t.Skip("set BETTOR_TEST_RANDOMX=1 with librandomx installed")
	}
	if _, err := openRandomX(); err != nil {
		t.Fatal(err)
	}
}

func TestNearestFiftyAndPath(t *testing.T) {
	var all []ticket
	for i := 0; i < 90; i++ {
		all = append(all, ticket{Proof: fmt.Sprintf("%0192x", i), Peer: peer.ID(fmt.Sprintf("relay%d", i)), Exit: true})
	}
	target := all[80].id()
	near := nearest(append([]ticket(nil), all...), target)
	if len(near) != 50 || near[0] != all[80] {
		t.Fatal("nearest lookup returned wrong peers")
	}
	for i := 1; i < len(near); i++ {
		a := distance(near[i-1].id(), target)
		b := distance(near[i].id(), target)
		if bytes.Compare(a[:], b[:]) > 0 {
			t.Fatal("incorrect XOR order")
		}
	}
	path, err := choose(near, false, 3)
	if err != nil || path[0] == path[1] || path[0] == path[2] || path[1] == path[2] {
		t.Fatal("invalid path", err)
	}
	if _, err := choose(near, true, 3); err == nil {
		t.Fatal("selected an exit without the requested service")
	}
}

func TestCellBoundaries(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	payload := bytes.Repeat([]byte("data"), 450)
	go func() { c := cellConn{Conn: a}; c.Write(payload); a.Close() }()
	c := cellConn{Conn: b}
	var got bytes.Buffer
	buf := make([]byte, 11)
	for {
		n, err := c.Read(buf)
		got.Write(buf[:n])
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(got.Bytes(), payload) {
		t.Fatal("data lost at cell boundary")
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
	if !local.refresh([]epoch{oldest, latest}) {
		t.Fatal("local identity expired early")
	}
	if err := local.admit(remote.self); err != nil {
		t.Fatal(err)
	}
	local.refresh([]epoch{latest})
	if local.count() != 0 || local.admit(remote.self) == nil {
		t.Fatal("accepted expired ticket")
	}
}

func TestDiscoveredHeaderAgreement(t *testing.T) {
	for _, agree := range []bool{true, false} {
		client := &http.Client{Transport: testTransport(func(req *http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			if req.URL.Host == "monero.fail" {
				fmt.Fprint(w, `{"monero":{"clear":["https://a.example","https://b.example","https://a.example:443","http://unused.example"]}}`)
				return w.Result(), nil
			}
			var q struct{ Method string }
			json.NewDecoder(req.Body).Decode(&q)
			result := map[string]any{"status": "OK"}
			switch q.Method {
			case "get_info":
				result["height"] = 30
				result["mainnet"] = true
				result["synchronized"] = true
			case "get_block_headers_range":
				headers := make([]map[string]any, 30)
				for i := range headers {
					headers[i] = map[string]any{"height": i, "hash": fmt.Sprintf("%064x", i), "wide_difficulty": "0xffff"}
				}
				result["headers"] = headers
			case "get_block_header_by_height":
				seed := 0
				if !agree && req.URL.Host == "b.example" {
					seed = 1
				}
				result["block_header"] = map[string]any{"height": 0, "hash": fmt.Sprintf("%064x", seed)}
			}
			json.NewEncoder(w).Encode(map[string]any{"result": result})
			return w.Result(), nil
		})}
		source := headerSource{client: client}
		window, _, err := source.window(context.Background())
		if (err == nil) != agree || agree && len(window) != 30 || len(source.nodes) != 2 {
			t.Fatalf("agree=%v hosts=%v window=%d err=%v", agree, source.nodes, len(window), err)
		}
	}
}
func servePing(out *node) {
	out.dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != out.service {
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
