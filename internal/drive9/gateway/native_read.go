package gateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"os"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/fdlimit"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

// ReadLimits are reserved by the execution group, never selected by the
// client. BodyBytes bounds private upload-pack negotiation buffers.
type ReadLimits struct {
	UID, GID, IDBytes uint32
	TmpBytes          uint64
	BodyBytes         int64
}

const pushReportBytes = (2 << 20) + 8192

// SupportsSmartHTTP requires a slot large enough for both reads and pushes.
// Push accounting includes the read costs and additional private buffers.
func (l ReadLimits) SupportsSmartHTTP(slot native.Resources) bool {
	return adapter.ValidIdentity(l.UID, l.GID, l.IDBytes) && l.fits(slot, true)
}

// fits checks configured payload limits before admission. The launcher
// must separately allow for allocation overhead and process working sets.
func (l ReadLimits) fits(slot native.Resources, push bool) bool {
	if !fdlimit.Valid(slot.FileDescriptors) || l.BodyBytes <= 0 || l.BodyBytes >= int64(math.MaxInt) || l.TmpBytes == 0 || l.TmpBytes > math.MaxInt64 {
		return false
	}
	page := uint64(os.Getpagesize())
	tmp := (l.TmpBytes + page - 1) / page * page
	fixed := uint64(l.IDBytes) + 8192
	if push {
		// Writable mounts also have a private 4 KiB hook socket tmpfs.
		tmp += page
		fixed += receive.MaxPrefixBytes + pushReportBytes + 1
	}
	if tmp > slot.TmpBytes || tmp > slot.MemoryBytes {
		return false
	}
	// bufferCGI probes one byte beyond each body and report limit.
	return fixed+uint64(l.BodyBytes)+1 <= slot.MemoryBytes-tmp
}

type readRunner func(context.Context, native.CGI, *filepipe.Endpoint, adapter.Launch, native.LaunchLimits, *os.File, *os.File) error

// ReadBinding opens the primary repository on this operation. The gateway
// invokes it only after admission and discovery validation and owns the result.
type ReadBinding func(context.Context) (io.Closer, error)

func (op *Operation) readHTTP(ctx context.Context, pool *native.Pool, group native.Group, limits ReadLimits, open ReadBinding, run readRunner) error {
	if op == nil || op.mux == nil || op.start.GetScope() == nil || op.start.GetLimits() == nil || pool == nil || group == nil || open == nil || run == nil || !limits.fits(pool.Reservation(), false) {
		return ErrProtocol
	}
	route, err := ParseSmart(op.start)
	if err != nil {
		return err
	}
	if route.Receive && !route.Discovery || op.start.PushIntent != nil || op.start.HttpRequest.ContentLength > limits.BodyBytes {
		return ErrProtocol
	}
	cgi := &cgiGroup{Group: group, limits: pool.LaunchLimits(limits.TmpBytes)}
	err = pool.Run(ctx, op.start.Scope.TenantId, cgi, func(active context.Context) error {
		stop := context.AfterFunc(active, func() { op.mux.cancel(active.Err()) })
		defer stop()
		var req native.CGI
		var e error
		if route.Discovery {
			req, e = op.cgiRequest(0)
			if e != nil {
				return e
			}
		}
		binding, e := open(active)
		if errors.As(e, &cgi.refusal) {
			return nil
		}
		if e != nil {
			return e
		}
		if binding == nil {
			return ErrProtocol
		}
		defer func() { cgi.closeErr = binding.Close() }()
		ep, l, e := op.NativeFiles(active, limits.UID, limits.GID, limits.IDBytes)
		if e != nil {
			return e
		}
		if l.Writable != 0 {
			return ErrProtocol
		}
		// Upload peers may wait for the read-only bind before sending data.
		var body bytes.Buffer
		if !route.Discovery {
			if e = bufferCGI(&body, op, limits.BodyBytes); e != nil {
				return e
			}
			req, e = op.cgiRequest(int64(body.Len()))
			if e != nil {
				return e
			}
		}
		return op.pipeCGI(active, cgi, &body, nil, op.ForwardCGI, func(c context.Context, in, out *os.File) error {
			return run(c, req, ep, l, cgi.limits, in, out)
		})
	})
	if err != nil {
		return op.capacityError(err)
	}
	if cgi.refusal.status != 0 {
		return op.RespondREST(cgi.refusal.status, nil)
	}
	return op.WriteBody(nil, true)
}

// The operation owns pipe allocation. Pool calls Verify only after it and
// both I/O goroutines have joined, including on partial setup or cancellation.
type cgiGroup struct {
	limits  native.LaunchLimits
	refusal bindFailure
	native.Group
	pipes    []*os.File
	closeErr error
}

func (g *cgiGroup) pipe() (*os.File, *os.File, error) {
	r, w, err := os.Pipe()
	if err == nil {
		g.pipes = append(g.pipes, r, w)
	}
	return r, w, err
}

func (g *cgiGroup) Verify() error {
	err := errors.Join(g.Group.Verify(), g.closeErr)
	for _, f := range g.pipes {
		if _, e := f.Stat(); !errors.Is(e, os.ErrClosed) {
			err = errors.Join(err, native.ErrResidual, e)
		}
	}
	return err
}

func (op *Operation) pipeCGI(ctx context.Context, group *cgiGroup, body io.Reader, delivered chan<- struct{}, consume func(io.Reader) error, run func(context.Context, *os.File, *os.File) error) error {
	in, w, err := group.pipe()
	if err != nil {
		return err
	}
	defer in.Close()
	defer w.Close()
	r, out, err := group.pipe()
	if err != nil {
		return err
	}
	defer r.Close()
	defer out.Close()
	active, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(active, func() { r.Close(); w.Close() })
	defer stop()
	sent, exited := make(chan error, 1), make(chan error, 1)
	go func() {
		err := run(active, in, out)
		in.Close()
		out.Close()
		if err != nil {
			if err != native.ErrSnapshotTooLarge {
				cancel()
				op.mux.cancel(err)
			}
			exited <- err
		}
		close(exited)
	}()
	// Snapshot rejection must precede any pipe I/O. Otherwise EOF or a
	// broken pipe cancels the session before we can respond after cleanup.
	if ready := group.limits.SnapshotReady; ready != nil {
		select {
		case <-ready:
		case e := <-exited:
			if e == native.ErrSnapshotTooLarge {
				group.refusal.status = 413
				return nil
			}
			if e != nil {
				return e
			}
		}
	}
	go func() {
		_, err := io.Copy(w, body)
		err = errors.Join(err, w.Close())
		if err != nil {
			cancel()
			op.mux.cancel(err)
		}
		if err == nil && delivered != nil {
			close(delivered)
		}
		sent <- err
	}()
	err = consume(r)
	if err != nil {
		cancel()
		op.mux.cancel(err)
	}
	return errors.Join(err, <-sent, <-exited, ctx.Err())
}

// Pool.Run returns bare capacity errors only before allocating a slot.
// Never translate a wrapped execution or teardown failure into a retry.
func (op *Operation) capacityError(err error) error {
	var code int
	switch err {
	case native.ErrTenantBusy:
		code = 429
	case native.ErrUnavailable:
		code = 503
	default:
		return err
	}
	if e := op.Respond(code, map[string]*pb.HeaderValues{"Retry-After": {Values: []string{"2"}}, "Cache-Control": {Values: []string{"no-store"}}}); e != nil {
		return e
	}
	return op.WriteBody(nil, true)
}
