//go:build linux || darwin

package native

import (
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"sync"
	"syscall"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"golang.org/x/sys/unix"
)

// AdapterProcess tracks both the trusted adapter and its private channel.
// Watch Lost throughout Git execution. Done signals that both the child
// and channel have stopped. Wait returns their terminal errors, including
// EOF or cancellation during intentional shutdown, never a Git result.
type AdapterProcess struct {
	lost   <-chan struct{}
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

func (p *AdapterProcess) Lost() <-chan struct{} { return p.lost }
func (p *AdapterProcess) Done() <-chan struct{} { return p.done }
func (p *AdapterProcess) Wait() error           { <-p.done; return p.err }
func (p *AdapterProcess) Stop()                 { p.cancel() }

func privatePair(watch *connectionWatch) (net.Conn, *os.File, error) {
	// Darwin does not provide SOCK_CLOEXEC. Prevent a concurrent Go exec
	// from seeing either descriptor before CloseOnExec has run.
	syscall.ForkLock.RLock()
	pair, e := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if e == nil {
		unix.CloseOnExec(pair[0])
		unix.CloseOnExec(pair[1])
	}
	syscall.ForkLock.RUnlock()
	if e != nil {
		return nil, nil, e
	}
	parent := os.NewFile(uintptr(pair[0]), "adapter-parent")
	defer parent.Close()
	child := os.NewFile(uintptr(pair[1]), "adapter-child")
	watch.track(parent, child)
	conn, e := net.FileConn(parent)
	if e != nil {
		child.Close()
		return nil, nil, e
	}
	watch.track(conn)
	return conn, child, nil
}

// startAdapter takes ownership of device even on failure. The device is
// mounted by the private namespace owner, never by the gateway process.
func startAdapter(ctx context.Context, device *os.File, ep *filepipe.Endpoint, l adapter.Launch, command func(context.Context) *exec.Cmd) (*AdapterProcess, error) {
	return launchAdapter(ctx, device, ep, l, command, (*exec.Cmd).Start, nil)
}

func launchAdapter(ctx context.Context, device *os.File, ep *filepipe.Endpoint, l adapter.Launch, command func(context.Context) *exec.Cmd, start func(*exec.Cmd) error, watch *connectionWatch) (*AdapterProcess, error) {
	if device == nil {
		return nil, syscall.EBADF
	}
	defer device.Close()
	if _, ok := ctx.Deadline(); !ok || ep == nil || command == nil {
		return nil, syscall.EINVAL
	}
	if _, e := l.Options(); e != nil {
		return nil, e
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	conn, child, e := privatePair(watch)
	if e != nil {
		return nil, e
	}
	defer child.Close()
	started := false
	defer func() {
		if !started {
			conn.Close()
		}
	}()
	config, w, e := os.Pipe()
	if e != nil {
		return nil, e
	}
	watch.track(config, w)
	defer config.Close()
	defer w.Close()
	ready, ack, e := os.Pipe()
	if e != nil {
		return nil, e
	}
	watch.track(ready, ack)
	defer ready.Close()
	defer ack.Close()
	run, cancel := context.WithCancel(ctx)
	cmd := command(run)
	cmd.Dir = "/"
	cmd.Env = []string{}
	cmd.ExtraFiles = []*os.File{device, child, config, ack}
	if e = start(cmd); e != nil {
		cancel()
		return nil, e
	}
	started = true
	// Release the child ends before waiting for EOF on either pipe.
	device.Close()
	child.Close()
	config.Close()
	ack.Close()
	p := &AdapterProcess{lost: run.Done(), cancel: cancel, done: make(chan struct{})}
	var wg sync.WaitGroup
	var processErr, channelErr error
	wg.Go(func() {
		processErr = cmd.Wait()
		cancel()
	})
	wg.Go(func() {
		channelErr = ep.ServeMonitored(run, conn, cancel)
		// EOF alone is never a readiness or completion signal.
		cancel()
	})
	go func() {
		wg.Wait()
		p.err = errors.Join(processErr, channelErr)
		close(p.done)
	}()
	if e = l.Handshake(run, w, ready); e != nil {
		p.Stop()
		return nil, errors.Join(e, p.Wait())
	}
	if e = run.Err(); e != nil {
		p.Stop()
		return nil, errors.Join(e, p.Wait())
	}
	return p, nil
}
