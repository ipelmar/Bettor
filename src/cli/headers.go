package cli

import (
	"context"
	"fmt"
	"time"

	"bettor/src/internal/chain"
)

func followHeaders(ctx context.Context, endpoint string) {
	source := chain.NewHeaderSource(endpoint, nil)
	defer source.CloseIdleConnections()
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		poll, cancel := context.WithTimeout(ctx, 15*time.Second)
		window, hosts, err := source.Window(poll)
		cancel()
		if err != nil {
			fmt.Printf("Header sync: %v\n", err)
		} else {
			tip := window[len(window)-1]
			fmt.Printf("Monero block %d  %x  (%s)\n", tip.Height, tip.Anchor, hosts)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
