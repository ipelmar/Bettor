package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
)

const ticketDifficulty = 60_000

type epoch struct {
	Height               uint64
	Anchor, Seed, Target [32]byte
}

type headerReader struct{ client *http.Client }

func (rdr headerReader) rpc(ctx context.Context, url, method string, params, out any) error {
	b, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": "bettor", "method": method, "params": params})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := rdr.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return fmt.Errorf("monerod returned %s", res.Status)
	}
	var r struct {
		Result json.RawMessage
		Error  *struct{ Message string }
	}
	if err = json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&r); err != nil {
		return err
	}
	if r.Error != nil {
		return errors.New(r.Error.Message)
	}
	var status struct {
		Status    string
		Untrusted bool
	}
	if err = json.Unmarshal(r.Result, &status); err != nil {
		return err
	}
	if status.Status != "OK" || status.Untrusted {
		return fmt.Errorf("unavailable trusted RPC result for %s", method)
	}
	return json.Unmarshal(r.Result, out)
}

type header struct {
	Height uint64
	Hash   string
	Wide   string `json:"wide_difficulty"`
	Orphan bool   `json:"orphan_status"`
}

func (rdr headerReader) headerAt(ctx context.Context, url string, h uint64) (header, [32]byte, error) {
	var result struct {
		Header header `json:"block_header"`
	}
	var digest [32]byte
	err := rdr.rpc(ctx, url, "get_block_header_by_height", map[string]uint64{"height": h}, &result)
	if err != nil {
		return header{}, digest, err
	}
	v := result.Header
	b, err := hex.DecodeString(v.Hash)
	if err != nil || len(b) != 32 || v.Height != h || v.Orphan {
		return v, digest, errors.New("invalid Monero header")
	}
	copy(digest[:], b)
	return v, digest, nil
}

func (rdr headerReader) currentWindow(ctx context.Context, url string) (window []epoch, err error) {
	var info struct {
		Height                uint64
		Mainnet, Synchronized bool
	}
	if err = rdr.rpc(ctx, url, "get_info", nil, &info); err != nil {
		return
	}
	if !info.Mainnet || !info.Synchronized || info.Height < 30 {
		return nil, errors.New("a synchronized mainnet monerod is required")
	}
	var batch struct {
		Headers []header `json:"headers"`
	}
	tip := info.Height - 1
	if err = rdr.rpc(ctx, url, "get_block_headers_range", map[string]uint64{"start_height": tip - 29, "end_height": tip}, &batch); err != nil {
		return
	}
	if len(batch.Headers) != 30 {
		return nil, errors.New("incomplete block window")
	}
	seeds := map[uint64][32]byte{}
	for i, anchor := range batch.Headers {
		var e epoch
		e.Height = tip - 29 + uint64(i)
		digest, err := hex.DecodeString(anchor.Hash)
		if err != nil || len(digest) != 32 || anchor.Height != e.Height || anchor.Orphan {
			return nil, errors.New("invalid window header")
		}
		copy(e.Anchor[:], digest)
		var sh uint64
		if e.Height > 2112 {
			sh = (e.Height - 65) &^ 2047
		}
		seed, ok := seeds[sh]
		if !ok {
			_, seed, err = rdr.headerAt(ctx, url, sh)
			if err != nil {
				return nil, err
			}
			seeds[sh] = seed
		}
		e.Seed = seed
		d, ok := new(big.Int).SetString(anchor.Wide, 0)
		if !ok || d.Sign() <= 0 || d.BitLen() > 128 {
			return nil, errors.New("invalid Monero difficulty")
		}
		// Admission uses the same work budget on every mainnet anchor.
		limit := new(big.Int).Lsh(big.NewInt(1), 256)
		limit.Sub(limit, big.NewInt(1))
		limit.Quo(limit, big.NewInt(ticketDifficulty)).FillBytes(e.Target[:])
		window = append(window, e)
	}
	return window, nil
}
