package main

import (
	"context"
	"errors"
	"net"

	"bettor/src/internal/netpolicy"
)

func (localNode *relayNode) dialExitDestination(ctx context.Context, destination string) (net.Conn, error) {
	dial := localNode.dial
	if localNode.service != "" && destination == "service.bettor:80" {
		return dial(ctx, "tcp", localNode.service)
	}
	host, port, err := net.SplitHostPort(destination)
	if err != nil || !localNode.internet || len(host) > 253 || (port != "80" && port != "443") {
		return nil, errors.New("destination denied")
	}
	resolvedAddresses, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return nil, err
	}
	for _, ip := range resolvedAddresses {
		if netpolicy.IsPublicIP(ip) {
			connection, err := dial(ctx, "tcp", net.JoinHostPort(ip.String(), port))
			if err == nil {
				return connection, nil
			}
		}
	}
	return nil, errors.New("no reachable public address")
}
