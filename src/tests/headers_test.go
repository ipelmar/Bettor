package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"bettor/src/internal/chain"
	"bettor/src/internal/node"
)

type testTransport func(*http.Request) (*http.Response, error)

func (f testTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestHeaderSelection(t *testing.T) {
	var heights []uint64
	client := &http.Client{Transport: testTransport(func(r *http.Request) (*http.Response, error) {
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
	window, err := chain.ReadHeaderWindow(context.Background(), client, "http://monero.test/json_rpc")
	if err != nil {
		t.Fatal(err)
	}
	e := window[len(window)-1]
	if window[0].Height != 4177 || e.Height != 4206 || len(heights) != 1 || heights[0] != 4096 || e.Target[0] != 0 || e.Target[1] != 1 || e.Target[2] != 23 {
		t.Fatalf("unexpected epoch %v, headers %v", e, heights)
	}
	var h [32]byte
	h[31] = 128
	if node.HashMeetsTarget(h, e.Target) {
		t.Fatal("accepted insufficient work")
	}
	h[31] = 0
	if !node.HashMeetsTarget(h, e.Target) {
		t.Fatal("rejected valid work")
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
		source := chain.NewHeaderSource("", client)
		window, _, err := source.Window(context.Background())
		if (err == nil) != agree || agree && len(window) != 30 {
			t.Fatalf("agree=%v window=%d err=%v", agree, len(window), err)
		}
	}
}
