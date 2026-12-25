package chain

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

const TicketDifficulty = 60_000

type WorkAnchor struct {
	Height               uint64
	Anchor, Seed, Target [32]byte
}

type headerReader struct{ client *http.Client }

func (reader headerReader) callJSONRPC(ctx context.Context, url, method string, params, out any) error {
	requestBody, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": "bettor", "method": method, "params": params})
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(requestBody))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := reader.client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return fmt.Errorf("monerod returned %s", response.Status)
	}
	var rpcResponse struct {
		Result json.RawMessage
		Error  *struct{ Message string }
	}
	if err = json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&rpcResponse); err != nil {
		return err
	}
	if rpcResponse.Error != nil {
		return errors.New(rpcResponse.Error.Message)
	}
	var status struct {
		Status    string
		Untrusted bool
	}
	if err = json.Unmarshal(rpcResponse.Result, &status); err != nil {
		return err
	}
	if status.Status != "OK" || status.Untrusted {
		return fmt.Errorf("unavailable trusted RPC result for %s", method)
	}
	return json.Unmarshal(rpcResponse.Result, out)
}

type header struct {
	Height uint64
	Hash   string
	Wide   string `json:"wide_difficulty"`
	Orphan bool   `json:"orphan_status"`
}

func (reader headerReader) readHeaderAtHeight(ctx context.Context, url string, height uint64) (header, [32]byte, error) {
	var result struct {
		Header header `json:"block_header"`
	}
	var digest [32]byte
	err := reader.callJSONRPC(ctx, url, "get_block_header_by_height", map[string]uint64{"height": height}, &result)
	if err != nil {
		return header{}, digest, err
	}
	blockHeader := result.Header
	requestBody, err := hex.DecodeString(blockHeader.Hash)
	if err != nil || len(requestBody) != 32 || blockHeader.Height != height || blockHeader.Orphan {
		return blockHeader, digest, errors.New("invalid Monero header")
	}
	copy(digest[:], requestBody)
	return blockHeader, digest, nil
}

func (reader headerReader) readCurrentHeaderWindow(ctx context.Context, url string) (window []WorkAnchor, err error) {
	var info struct {
		Height                uint64
		Mainnet, Synchronized bool
	}
	if err = reader.callJSONRPC(ctx, url, "get_info", nil, &info); err != nil {
		return
	}
	if !info.Mainnet || !info.Synchronized || info.Height < 30 {
		return nil, errors.New("a synchronized mainnet monerod is required")
	}
	var batch struct {
		Headers []header `json:"headers"`
	}
	tip := info.Height - 1
	if err = reader.callJSONRPC(ctx, url, "get_block_headers_range", map[string]uint64{"start_height": tip - 29, "end_height": tip}, &batch); err != nil {
		return
	}
	if len(batch.Headers) != 30 {
		return nil, errors.New("incomplete block window")
	}
	seeds := map[uint64][32]byte{}
	for offset, anchor := range batch.Headers {
		var workAnchorEntry WorkAnchor
		workAnchorEntry.Height = tip - 29 + uint64(offset)
		digest, err := hex.DecodeString(anchor.Hash)
		if err != nil || len(digest) != 32 || anchor.Height != workAnchorEntry.Height || anchor.Orphan {
			return nil, errors.New("invalid window header")
		}
		copy(workAnchorEntry.Anchor[:], digest)
		var seedHeight uint64
		if workAnchorEntry.Height > 2112 {
			seedHeight = (workAnchorEntry.Height - 65) &^ 2047
		}
		seed, ok := seeds[seedHeight]
		if !ok {
			_, seed, err = reader.readHeaderAtHeight(ctx, url, seedHeight)
			if err != nil {
				return nil, err
			}
			seeds[seedHeight] = seed
		}
		workAnchorEntry.Seed = seed
		d, ok := new(big.Int).SetString(anchor.Wide, 0)
		if !ok || d.Sign() <= 0 || d.BitLen() > 128 {
			return nil, errors.New("invalid Monero difficulty")
		}
		// Admission uses the same work budget on every mainnet anchor.
		limit := new(big.Int).Lsh(big.NewInt(1), 256)
		limit.Sub(limit, big.NewInt(1))
		limit.Quo(limit, big.NewInt(TicketDifficulty)).FillBytes(workAnchorEntry.Target[:])
		window = append(window, workAnchorEntry)
	}
	return window, nil
}

// ReadHeaderWindow reads Bettor's admission anchors from a specific Monero daemon.
func ReadHeaderWindow(ctx context.Context, client *http.Client, endpoint string) ([]WorkAnchor, error) {
	return (headerReader{client}).readCurrentHeaderWindow(ctx, endpoint)
}
