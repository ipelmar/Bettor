package cli

import (
	"context"
	"net"
	"time"

	socksproxy "golang.org/x/net/proxy"
)

func probeSOCKSCircuit(parent context.Context, proxyAddr, target string) error {
	if _, _, err := net.SplitHostPort(target); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, 35*time.Second)
	defer cancel()
	d, err := socksproxy.SOCKS5("tcp", proxyAddr, nil, &net.Dialer{})
	if err != nil {
		return err
	}
	c, err := d.(socksproxy.ContextDialer).DialContext(ctx, "tcp", target)
	if err == nil {
		c.Close()
	}
	return err
}
