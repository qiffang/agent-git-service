//go:build linux || darwin

package native

import (
	"context"
	"errors"
	"io"
	"net"
	"time"

	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

// The private init reports either one hook connection or Git exiting before
// any hook ran. Only Gate.Report may validate the latter's all-ng response.
func servePublication(ctx context.Context, conn net.Conn, gate *receive.Gate) error {
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	var kind [1]byte
	if _, err := io.ReadFull(conn, kind[:]); err != nil {
		return err
	}
	switch kind[0] {
	case 0:
		if err := requireEOF(conn); err != nil {
			return err
		}
		return ctx.Err()
	case 1:
		if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
			return err
		}
		publish, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		return gate.Serve(publish, conn, conn)
	default:
		return receive.ErrProtocol
	}
}

// Called after switching roots and dropping privileges. Closing the listener
// on Git exit wakes Accept even when Git rejected every command locally.
func runWithHook(l net.Listener, parent net.Conn, run func() error) error {
	defer parent.Close()
	done := make(chan error, 1)
	go func() {
		c, err := l.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				_, err = parent.Write([]byte{0})
			}
			done <- err
			return
		}
		l.Close()

		deadline := time.Now().Add(2 * time.Second)
		if err = c.SetDeadline(deadline); err == nil {
			err = parent.SetDeadline(deadline)
		}
		if err == nil {
			_, err = parent.Write([]byte{1})
		}
		if err == nil {
			err = receive.Relay(c, c, parent)
		}
		c.Close()
		done <- err
	}()
	err := run()
	l.Close()
	if err != nil {
		parent.Close()
	}
	return errors.Join(err, <-done)
}
