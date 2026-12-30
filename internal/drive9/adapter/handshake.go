package adapter

import (
	"context"
	"crypto/subtle"
	"io"
	"os"
	"syscall"

	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
)

// Handshake owns the parent ends of both pipes after the adapter starts.
// The launcher must close its copies of the child ends before calling.
// Readiness only confirms initialization. Supervise the process and the
// associated file endpoint for the entire operation.
func (l Launch) Handshake(ctx context.Context, config, ready *os.File) error {
	if config != nil {
		defer config.Close()
	}
	if ready != nil {
		defer ready.Close()
	}
	deadline, ok := ctx.Deadline()
	if !ok || config == nil || ready == nil || config == ready {
		return syscall.EINVAL
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := config.SetWriteDeadline(deadline); err != nil {
		return err
	}
	if err := ready.SetReadDeadline(deadline); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { config.Close(); ready.Close() })
	defer stop()
	if err := l.Write(config); err != nil {
		return err
	}
	if err := config.Close(); err != nil {
		return err
	}
	var got filepipe.Ticket
	if _, err := io.ReadFull(ready, got[:]); err != nil {
		return err
	}
	if subtle.ConstantTimeCompare(got[:], l.Ticket[:]) != 1 {
		return filepipe.ErrPipe
	}
	var tail [1]byte
	if n, e := io.ReadFull(ready, tail[:]); n != 0 || e != io.EOF {
		return filepipe.ErrPipe
	}
	return ctx.Err()
}
