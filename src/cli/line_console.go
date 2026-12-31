package cli

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

func (p *console) runLineConsole() error {
	fmt.Println("BETTOR  /  NETWORK CONSOLE\n[m] Mining & identity   [v] Network visibility   [p] SOCKS port\n[check HOST:PORT] Open a circuit   [h N] Circuit hops   [s] Status   [q] Detach\nEnter a command and press Return.")
	commands := make(chan string)
	scanResult := make(chan error, 1)
	go func() {
		defer close(commands)
		scanner := bufio.NewScanner(os.Stdin)
		defer func() { scanResult <- scanner.Err() }()
		for scanner.Scan() {
			select {
			case commands <- scanner.Text():
			case <-p.ctx.Done():
				return
			}
		}
	}()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	previous := ""
	for {
		if err := p.request("status", 0); err != nil {
			return err
		}
		if status := fmt.Sprintf("Identity %s | Visible %t | Verified peers %d | Web exits %d | SOCKS %s | Last circuit %s | Hops %d", p.state.Phase, p.state.Visible, p.state.Peers, p.state.Exits, p.state.Proxy, p.state.Traffic, p.state.Hops); status != previous {
			fmt.Println(status)
			previous = status
		}
		select {
		case <-p.ctx.Done():
			return nil
		case <-ticker.C:
		case line, ok := <-commands:
			if !ok {
				return <-scanResult
			}
			args := strings.Fields(line)
			if len(args) == 0 {
				continue
			}
			var err error
			switch args[0] {
			case "h":
				if len(args) != 2 {
					err = errors.New("use h NUMBER")
				} else {
					var hops int
					hops, err = strconv.Atoi(args[1])
					if err == nil {
						err = p.request("h", hops)
					}
				}
			case "m":
				err = p.request("m", 0)
			case "v":
				err = p.request("v", 0)
			case "p":
				err = p.request("p", 0)
			case "s":
				previous = ""
			case "q":
				return nil
			case "check":
				if len(args) != 2 {
					err = errors.New("use check HOST:PORT")
				} else {
					if p.state.Proxy == "" {
						err = errors.New("turn on SOCKS first")
					} else {
						err = probeSOCKSCircuit(p.ctx, p.state.Proxy, args[1])
					}
					if err == nil {
						fmt.Println("Circuit connected")
					}
				}
			default:
				err = errors.New("use m, v, p, s, check HOST:PORT or q")
			}
			if err != nil {
				fmt.Println("Unavailable:", err)
			}
		}
	}
}
