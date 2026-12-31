package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"bettor/src/internal/control"
	"golang.org/x/sys/unix"
)

type console struct {
	ctx context.Context

	client     *control.Client
	connection net.Conn
	state      control.State
}

func (c *console) request(action string, hops int) error {
	if err := c.ctx.Err(); err != nil {
		return err
	}
	if err := c.connection.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return err
	}
	stop := context.AfterFunc(c.ctx, func() { _ = c.connection.Close() })
	defer stop()
	state, err := c.client.Send(action, hops)
	var networkError net.Error
	if errors.As(err, &networkError) && networkError.Timeout() {
		_ = c.connection.Close()
	} else {
		_ = c.connection.SetDeadline(time.Time{})
	}
	c.state = state
	return err
}

func attachToBackgroundNode(data string, shutdown bool) error {
	dir := filepath.Join(data, "control")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if err := os.Chmod(dir, 0700); err != nil {
		return err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "launch.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX); err != nil {
		return err
	}
	socket := filepath.Join(dir, "node.sock")
	conn, err := net.Dial("unix", socket)
	if err != nil {
		if !errors.Is(err, syscall.ECONNREFUSED) && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if shutdown {
			fmt.Println("Node is already stopped.")
			return nil
		}
		if info, statErr := os.Lstat(socket); statErr == nil {
			if info.Mode()&os.ModeSocket == 0 {
				return fmt.Errorf("control socket path is occupied by a non-socket: %s", socket)
			}
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return statErr
		}
		if err := os.Remove(socket); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		exe, err := os.Executable()
		if err != nil {
			return err
		}
		file, err := os.OpenFile(filepath.Join(dir, "node.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
		if err != nil {
			return err
		}
		cmd := exec.Command(exe, append([]string{"-background-worker"}, os.Args[1:]...)...)
		cmd.Stdout = file
		cmd.Stderr = file
		cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		err = cmd.Start()
		file.Close()
		if err != nil {
			return err
		}
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		deadline := time.NewTimer(15 * time.Second)
		defer deadline.Stop()
		for conn == nil {
			select {
			case err := <-done:
				return fmt.Errorf("node exited during startup (%v), see %s", err, file.Name())
			case <-deadline.C:
				cmd.Process.Kill()
				<-done
				return errors.New("node startup timed out")
			case <-time.After(50 * time.Millisecond):
				conn, _ = net.Dial("unix", socket)
			}
		}
	}
	defer conn.Close()
	unix.Flock(int(lock.Fd()), unix.LOCK_UN)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	c := console{ctx: ctx, client: control.NewClient(conn), connection: conn}
	if shutdown {
		if err := c.request("stop", 0); err != nil {
			return err
		}
		fmt.Println("Stopping node.")
		return nil
	}
	if err := c.request("status", 0); err != nil {
		return err
	}
	if err := c.run(); err != nil && ctx.Err() == nil && !errors.Is(err, io.EOF) {
		return err
	}
	if ctx.Err() != nil {
		return nil
	}
	if err := c.request("detach", 0); err != nil {
		return err
	}
	if c.state.Active() {
		fmt.Println("Node running in background. Open bettor to reconnect.")
	} else {
		fmt.Println("Detached. No node services enabled.")
	}
	return nil
}
