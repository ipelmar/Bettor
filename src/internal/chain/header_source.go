package chain

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"bettor/src/internal/netpolicy"
)

type HeaderSource struct {
	endpoint  string
	client    *http.Client
	nodes     []string
	refreshed time.Time
}

func NewHeaderSource(endpoint string, client *http.Client) *HeaderSource {
	if client != nil {
		return &HeaderSource{endpoint: endpoint, client: client}
	}
	if endpoint != "" {
		return &HeaderSource{endpoint: endpoint, client: http.DefaultClient}
	}
	// Resolve once and dial the checked IP. Directory entries can be submitted by anyone.
	transport := &http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, err
		}
		resolvedAddresses, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		if err != nil {
			return nil, err
		}
		var dial net.Dialer
		for _, ip := range resolvedAddresses {
			if netpolicy.IsPublicIP(ip) {
				conn, err := dial.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
				if err == nil {
					return conn, nil
				}
			}
		}
		return nil, errors.New("no reachable public IP")
	}, IdleConnTimeout: time.Minute}
	return &HeaderSource{client: &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

func (source *HeaderSource) discover(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, "GET", "https://monero.fail/nodes.json", nil)
	if err != nil {
		return err
	}
	res, err := source.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return fmt.Errorf("node directory returned %s", res.Status)
	}
	var list struct {
		Monero struct {
			Clear []string
			Web   []string `json:"web_compatible"`
		}
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 2<<20)).Decode(&list); err != nil {
		return err
	}
	var nodes []string
	seen := map[string]bool{}
	for _, raw := range append(list.Monero.Clear, list.Monero.Web...) {
		u, err := url.Parse(raw)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil {
			continue
		}
		host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
		if seen[host] {
			continue
		}
		seen[host] = true
		nodes = append(nodes, "https://"+u.Host+"/json_rpc")
	}
	if len(nodes) < 2 {
		return errors.New("directory returned fewer than two HTTPS nodes")
	}
	source.nodes = nodes
	source.refreshed = time.Now()
	return nil
}

func (source *HeaderSource) Window(ctx context.Context) ([]WorkAnchor, string, error) {
	reader := headerReader{source.client}
	if source.endpoint != "" {
		headerWindow, err := reader.readCurrentHeaderWindow(ctx, source.endpoint)
		label := "Configured daemon"
		if u, e := url.Parse(source.endpoint); e == nil {
			label = u.Hostname()
		}
		return headerWindow, label, err
	}
	if time.Since(source.refreshed) > time.Hour {
		if err := source.discover(ctx); err != nil && len(source.nodes) == 0 {
			return nil, "Discovering nodes", err
		}
	}
	type result struct {
		host   string
		window []WorkAnchor
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	count := min(5, len(source.nodes))
	results := make(chan result, count)
	for i := 0; i < count; i++ {
		randomIndex := i + rand.IntN(len(source.nodes)-i)
		source.nodes[i], source.nodes[randomIndex] = source.nodes[randomIndex], source.nodes[i]
		go func(endpoint string) {
			headerWindow, err := reader.readCurrentHeaderWindow(ctx, endpoint)
			if err != nil {
				headerWindow = nil
			}
			u, _ := url.Parse(endpoint)
			results <- result{u.Hostname(), headerWindow}
		}(source.nodes[i])
	}
	var received []result
	for range count {
		select {
		case <-ctx.Done():
			return nil, "Header discovery", ctx.Err()
		case r := <-results:
			if len(r.window) == 0 {
				continue
			}
			for _, prev := range received {
				if slices.Equal(prev.window, r.window) {
					return r.window, prev.host + " + " + r.host, nil
				}
			}
			received = append(received, r)
		}
	}
	return nil, "Header discovery", errors.New("no two discovered nodes agreed on the current header window")
}

func (source *HeaderSource) CloseIdleConnections() { source.client.CloseIdleConnections() }
