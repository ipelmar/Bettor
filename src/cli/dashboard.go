package cli

import (
	"bettor/src/internal/control"
	"bettor/src/internal/node"

	"context"
	"fmt"
	"os"
	"strings"
	"unicode"

	"golang.org/x/sys/unix"
)

type dashboard struct {
	selected        int
	editing, busy   bool
	target, message string
	result          chan error
}

func (p *console) run() error {
	fd := int(os.Stdin.Fd())
	orig, err := unix.IoctlGetTermios(fd, unix.TCGETS)
	if err != nil || os.Getenv("TERM") == "dumb" {
		return p.runLineConsole()
	}
	if _, err := unix.IoctlGetWinsize(int(os.Stdout.Fd()), unix.TIOCGWINSZ); err != nil {
		return p.runLineConsole()
	}
	mode := *orig
	mode.Lflag &^= unix.ICANON | unix.ECHO
	mode.Cc[unix.VMIN] = 1
	mode.Cc[unix.VTIME] = 0
	if err := unix.IoctlSetTermios(fd, unix.TCSETS, &mode); err != nil {
		return err
	}
	defer unix.IoctlSetTermios(fd, unix.TCSETS, orig)
	fmt.Print("\033[?1049h\033[?25l")
	defer fmt.Print("\033[0m\033[?25h\033[?1049l")
	d := dashboard{result: make(chan error, 1)}

	ctx, cancel := context.WithCancel(p.ctx)
	defer cancel()
	previous := ""
	for ctx.Err() == nil {
		select {
		case err := <-d.result:
			d.busy = false
			d.message = "Circuit connected"
			if err != nil {
				d.message = err.Error()
			}
		default:
		}
		if err := p.request("status", 0); err != nil {
			return err
		}
		frame := d.frame(p.state)
		if frame != previous {
			fmt.Print(frame)
			previous = frame
		}
		key, err := readKey(fd, 250)
		if err != nil {
			return err
		}
		if key == "" {
			continue
		}
		if d.editing {
			switch key {
			case "escape":
				d.editing = false
			case "backspace":
				if len(d.target) > 0 {
					d.target = d.target[:len(d.target)-1]
				}
			case "enter":
				d.editing = false
				if p.state.Proxy == "" {
					d.message = "Turn on the SOCKS proxy first."
					continue
				}
				d.busy = true
				d.message = "Opening circuit…"
				go func(addr, target string) { d.result <- probeSOCKSCircuit(ctx, addr, target) }(p.state.Proxy, d.target)
			default:
				if len(key) == 1 && key[0] >= 32 && key[0] < 127 && len(d.target) < 280 {
					d.target += key
				}
			}
			continue
		}
		switch key {
		case "q", "Q":
			return nil
		case "up", "k":
			d.selected = (d.selected + 4) % 5
			continue
		case "down", "j", "\t":
			d.selected = (d.selected + 1) % 5
			continue
		case "h", "H":
			d.selected = 4
			continue
		case "left", "right":
			if d.selected == 4 {
				delta := 1
				if key == "left" {
					delta = -1
				}
				p.request("h", max(1, min(node.MaxHops, p.state.Hops+delta)))
			}
			continue
		case "m":
			d.selected = 0
		case "v":
			d.selected = 1
		case "p":
			d.selected = 2
		case "c":
			d.selected = 3
		case "enter", " ":
		default:
			continue
		}
		d.message = ""
		switch d.selected {
		case 0:
			err = p.request("m", 0)
		case 1:
			err = p.request("v", 0)
		case 2:
			err = p.request("p", 0)
		case 4:
			p.request("h", p.state.Hops%node.MaxHops+1)
		case 3:
			if !d.busy {
				d.editing = true
			}
		}
		if err != nil {
			d.message = err.Error()
		}
	}
	return nil
}

func readByte(fd, timeout int) (int, error) {
	fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	n, err := unix.Poll(fds, timeout)
	if err == unix.EINTR || n == 0 && err == nil {
		return -1, nil
	}
	if err != nil {
		return -1, err
	}
	var b [1]byte
	n, err = unix.Read(fd, b[:])
	if err != nil {
		return -1, err
	}
	if n == 0 {
		return -1, fmt.Errorf("terminal closed")
	}
	return int(b[0]), nil
}
func readKey(fd, timeout int) (string, error) {
	b, err := readByte(fd, timeout)
	if err != nil || b < 0 {
		return "", err
	}
	switch b {
	case 27:
		prefix, err := readByte(fd, 50)
		if err != nil {
			return "", err
		}
		if prefix < 0 {
			return "escape", nil
		}
		if prefix == '[' || prefix == 'O' {
			end, err := readByte(fd, 50)
			if err != nil {
				return "", err
			}
			switch end {
			case 'A':
				return "up", nil
			case 'C':
				return "right", nil
			case 'D':
				return "left", nil
			case 'B':
				return "down", nil
			}
		}
		return "", nil
	case 10, 13:
		return "enter", nil
	case 8, 127:
		return "backspace", nil
	}
	return string(rune(b)), nil
}

func (d *dashboard) frame(s control.State) string {
	width := 76
	if size, err := unix.IoctlGetWinsize(int(os.Stdout.Fd()), unix.TIOCGWINSZ); err == nil && size.Col > 1 {
		width = min(width, int(size.Col)-1)
	}
	var b strings.Builder
	b.WriteString("\033[H")
	color := os.Getenv("NO_COLOR") == ""
	line := func(style, text string) {
		clean := []rune(strings.Map(func(r rune) rune {
			if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
				return ' '
			}
			return r
		}, text))
		if len(clean) > width {
			clean = append(clean[:width-1], '…')
		}
		if color {
			b.WriteString("\033[" + style + "m")
		}
		b.WriteString(string(clean))
		b.WriteString("\033[0m\033[K\r\n")
	}
	line("1;96", "  BETTOR   /   Network console")
	line("36", strings.Repeat("─", width))
	states := []string{"OFF", "OFF", "OFF", "CONNECT", fmt.Sprintf("‹ %d ›", s.Hops)}
	if s.Mining {
		states[0] = "ON"
	}
	if s.Visible {
		states[1] = "ON"
	}
	if s.Proxy != "" {
		states[2] = s.Proxy
	}
	for i, label := range []string{"Mining & identity", "Relay visibility", "SOCKS proxy", "Check circuit", "Circuit hops"} {
		prefix, style := "  ", "37"
		if states[i] == "ON" {
			style = "92"
		}
		if d.selected == i {
			prefix = "› "
			style = "1;30;106"
		}
		line(style, fmt.Sprintf("%s[%c] %-20s  %s", prefix, "mvpch"[i], label, states[i]))
	}
	line("36", strings.Repeat("─", width))
	line("1;97", fmt.Sprintf("  %d verified peers    %d nearby web exits", s.Peers, s.Exits))
	line("37", "  Identity   "+s.Phase)
	if s.Headers != "" {
		line("37", "  Headers    "+s.Headers)
	}
	line("37", "  Circuit    "+s.Traffic)
	if s.Event != "" {
		line("90", "  Log        "+strings.TrimSpace(s.Event))
	}
	if d.message != "" {
		line("93", "  "+d.message)
	}
	if d.editing {
		line("1;96", "  Destination (host:port)  "+d.target+"▏")
		line("90", "  Enter  Connect    Esc  Cancel")
	} else if d.selected == 4 {
		line("90", "  ← →  Change hops    Includes exit    Q  Detach")
	} else {
		line("90", "  ↑ ↓  Select    Enter  Activate    Q  Detach")
	}
	b.WriteString("\033[J")
	return b.String()
}
