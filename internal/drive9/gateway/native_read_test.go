package gateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"testing"
	"time"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

type readGroup struct{ verify error }

func (readGroup) Start(context.Context) error { return nil }
func (readGroup) StopProcesses() error        { return nil }
func (readGroup) StopFilesystem() error       { return nil }
func (readGroup) ClosePipes() error           { return nil }
func (g readGroup) Verify() error             { return g.verify }

func TestNativeReadHTTP(t *testing.T) {
	for _, name := range []string{"frozen", "oversized snapshot", "discovery", "upload", "writable", "receive", "overflow", "declared", "stalled", "bad CGI", "exit", "cleanup", "invalid-header", "denied", "nil-binding", "close-error"} {
		t.Run(name, func(t *testing.T) {
			st := discovery()
			st.Limits = &pb.SessionLimits{MaxPushBytes: 128}
			w := &wire{ctx: t.Context(), out: make(chan *pb.AGSFrame, 8)}
			op := cgiOperation(t, st, w)
			m := op.mux
			opened, closed := 0, 0
			open := func(context.Context) (io.Closer, error) {
				opened++
				if name == "frozen" {
					return nil, failedBind("ERR_REPO_FROZEN")
				}
				if name == "denied" {
					return nil, ErrDenied
				}
				if name == "nil-binding" {
					return nil, nil
				}
				m.bound[1] = &repository{m: m, writable: name == "writable"}
				return bindingClose(func() error {
					closed++
					if name == "close-error" {
						return io.ErrClosedPipe
					}
					return nil
				}), nil
			}
			m.eof = true
			want := ""
			kind := "git-receive-pack-advertisement"
			if name != "discovery" && name != "invalid-header" {
				want = "0000"
				kind = "git-upload-pack-result"
				st.HttpRequest = &pb.HttpRequestMeta{Method: "POST", Path: "/gs1/demo.git/git-upload-pack", ContentLength: -1, HasBody: true, Headers: map[string]*pb.HeaderValues{"Content-Type": {Values: []string{"application/x-git-upload-pack-request"}}}}
				if name == "receive" {
					st.HttpRequest.Path = "/gs1/demo.git/git-receive-pack"
					st.HttpRequest.Headers["Content-Type"].Values[0] = "application/x-git-receive-pack-request"
				}
				if name == "declared" {
					st.HttpRequest.ContentLength = 5
				}
				m.eof = false
				m.remaining = -1
				m.limit = 128
				m.chunks = make(chan *pb.HttpBodyChunk, 1)
				if name != "stalled" {
					data := want
					if name == "overflow" {
						data += "x"
					}
					m.chunks <- &pb.HttpBodyChunk{Data: []byte(data), Eof: true}
					m.ended.Store(true)
				}
			}
			if name == "invalid-header" {
				st.HttpRequest.Headers = map[string]*pb.HeaderValues{"Git-Protocol": {Values: []string{"bad\x00"}}}
			}
			group := readGroup{}
			if name == "cleanup" {
				group.verify = io.ErrClosedPipe
			}
			timeout := 3 * time.Second
			if name == "stalled" {
				timeout = 100 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			called := false
			pool := testNativePool()
			if name == "oversized snapshot" {
				pool = diskHTTPPool(t)
			}
			err := op.readHTTP(ctx, pool, group, ReadLimits{UID: 1001, GID: 1002, IDBytes: 8192, TmpBytes: 1 << 20, BodyBytes: 4}, open, func(_ context.Context, req native.CGI, ep *filepipe.Endpoint, l adapter.Launch, lim native.LaunchLimits, in, out *os.File) error {
				called = true
				if name == "oversized snapshot" {
					return native.ErrSnapshotTooLarge
				}
				data, e := io.ReadAll(in)
				if e != nil || string(data) != want || req.Length != int64(len(want)) || req.Discovery != (want == "") || req.Receive != req.Discovery || ep == nil || l.Writable != 0 || lim.TmpBytes != 1<<20 || lim.FileDescriptors != 128 {
					t.Error("invalid launch", req, string(data), e)
				}
				if name == "bad CGI" {
					kind = "invalid"
				}
				if _, e = io.WriteString(out, "Content-Type: application/x-"+kind+"\r\n\r\n0000"); e != nil {
					return e
				}
				if name == "exit" {
					return io.ErrUnexpectedEOF
				}
				return nil
			})
			if name == "oversized snapshot" {
				if err != nil || !called || closed != 1 || w.next(t).GetHttpResponseHead().GetStatusCode() != 413 || !op.res.complete() {
					t.Fatal(err, called, closed)
				}
				return
			}
			if name == "frozen" {
				if err != nil || called || w.next(t).GetHttpResponseHead().GetStatusCode() != 403 || !op.res.complete() {
					t.Fatal(err, called)
				}
				return
			}
			success := name == "discovery" || name == "upload"
			wantRun := success || name == "bad CGI" || name == "exit" || name == "cleanup" || name == "close-error"
			wantClose := wantRun || name == "writable" || name == "stalled" || name == "overflow"
			if (opened == 1) != (wantClose || name == "denied" || name == "nil-binding") || (closed == 1) != wantClose || opened > 1 || closed > 1 {
				t.Fatal(opened, closed)
			}
			if name == "close-error" && (!errors.Is(err, native.ErrResidual) || !errors.Is(err, io.ErrClosedPipe)) {
				t.Fatal(err)
			}
			if success != (err == nil) || op.res.complete() != success || called != wantRun {
				t.Fatal(err, called, op.res.complete())
			}
			if name == "stalled" && !errors.Is(err, context.DeadlineExceeded) || name == "cleanup" && !errors.Is(err, native.ErrResidual) || name == "exit" && !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatal(err)
			}
			if success {
				if len(w.out) != 3 {
					t.Fatal(len(w.out))
				}
				<-w.out
				if string((<-w.out).GetHttpResponseChunk().Data) != "0000" || !(<-w.out).GetHttpResponseChunk().Eof {
					t.Fatal("response")
				}
			}
		})
	}
}

func TestCapacityResponse(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code int
	}{
		{native.ErrTenantBusy, 429}, {native.ErrUnavailable, 503},
		{errors.Join(native.ErrUnavailable, native.ErrResidual), 0}, {context.Canceled, 0},
	} {
		w := &wire{ctx: t.Context(), out: make(chan *pb.AGSFrame, 4)}
		op := cgiOperation(t, discovery(), w)
		err := op.capacityError(tc.err)
		if tc.code == 0 {
			if err != tc.err || len(w.out) != 0 {
				t.Fatal("execution failure translated", err)
			}
			continue
		}
		if err != nil || len(w.out) != 2 {
			t.Fatal(err, len(w.out))
		}
		h := w.next(t).GetHttpResponseHead()
		if int(h.GetStatusCode()) != tc.code || h.Headers["Retry-After"].Values[0] != "2" || !w.next(t).GetHttpResponseChunk().GetEof() {
			t.Fatal(h)
		}
		if op.capacityError(tc.err) == nil || len(w.out) != 0 {
			t.Fatal("second response")
		}
	}
}

func TestBusyPushBeforeBind(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool := testNativePool()
	entered := make(chan struct{}, 2)
	done := make(chan error, 2)
	release := make(chan struct{})
	for range 2 {
		go func() {
			done <- pool.Run(ctx, "t", readGroup{}, func(ctx context.Context) error {
				entered <- struct{}{}
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
		}()
	}
	for range 2 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	stRead := discovery()
	stRead.Limits = &pb.SessionLimits{MaxPushBytes: 4096}
	readWire := &wire{ctx: ctx, out: make(chan *pb.AGSFrame, 4)}
	read := cgiOperation(t, stRead, readWire)
	readErr := read.readHTTP(ctx, pool, readGroup{}, ReadLimits{TmpBytes: 4096, BodyBytes: 4096}, func(context.Context) (io.Closer, error) {
		t.Error("repository opened while tenant busy")
		return nil, ErrProtocol
	}, func(context.Context, native.CGI, *filepipe.Endpoint, adapter.Launch, native.LaunchLimits, *os.File, *os.File) error {
		t.Error("discovery launched while tenant busy")
		return ErrProtocol
	})
	if readErr != nil || !read.res.complete() || readWire.next(t).GetHttpResponseHead().GetStatusCode() != 429 || !readWire.next(t).GetHttpResponseChunk().GetEof() {
		t.Fatal("busy discovery", readErr)
	}
	s, w, _, st := setup(t, func(c context.Context, op *Operation) error {
		return op.pushHTTP(c, policy{"repo"}, pool, readGroup{}, ReadLimits{TmpBytes: 4096, BodyBytes: 4096}, func(context.Context, native.CGI, *filepipe.Endpoint, adapter.Launch, native.LaunchLimits, *os.File, *os.File, *receive.Gate) error {
			t.Error("started")
			return ErrProtocol
		})
	})
	st.HttpRequest.Path = "/space/repo.git/git-receive-pack"
	st.PushIntent = &pb.FrozenPushIntent{}
	err := s.Handle(w)
	close(release)
	for range 2 {
		if e := <-done; e != nil {
			t.Fatal(e)
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	if w.next(t).GetHttpResponseHead().GetStatusCode() != 429 || !w.next(t).GetHttpResponseChunk().GetEof() || !w.next(t).GetFinish().GetCompleted() {
		t.Fatal("missing capacity response")
	}
}

func testNativePool() *native.Pool {
	total := native.Resources{MemoryBytes: 8 << 30, Processes: 256, FileDescriptors: 1024, TmpBytes: 16 << 20}
	slot := native.Resources{MemoryBytes: 1 << 30, Processes: 32, FileDescriptors: 128, TmpBytes: 2 << 20}
	p, err := native.NewPool(total, slot)
	if err != nil {
		panic(err)
	}
	return p
}

func TestNativeReservation(t *testing.T) {
	page := uint64(os.Getpagesize())
	limits := ReadLimits{TmpBytes: page + 1, IDBytes: 4096, BodyBytes: 1024}
	for _, push := range []bool{false, true} {
		tmp := page * 2
		memory := tmp + 4096 + 8192 + 1025
		if push {
			tmp += page
			memory += page + (1 << 20) + (2 << 20) + 8192 + 1
		}
		slot := native.Resources{TmpBytes: tmp, MemoryBytes: memory, FileDescriptors: 10}
		if !limits.fits(slot, push) {
			t.Fatal("exact budget", push)
		}
		slot.TmpBytes--
		if limits.fits(slot, push) {
			t.Fatal("tmpfs overcommit", push)
		}
		slot.TmpBytes++
		slot.MemoryBytes--
		if limits.fits(slot, push) {
			t.Fatal("memory overcommit", push)
		}
	}
	slot := native.Resources{TmpBytes: ^uint64(0), MemoryBytes: ^uint64(0), FileDescriptors: 128}
	for _, n := range []uint64{0, 9, ^uint64(0)} {
		bad := slot
		bad.FileDescriptors = n
		if limits.fits(bad, true) || limits.fits(bad, false) {
			t.Fatal("invalid FD ceiling", n)
		}
	}
	for _, invalid := range []ReadLimits{{TmpBytes: 1}, {BodyBytes: 1}, {TmpBytes: 1, BodyBytes: -1}, {TmpBytes: ^uint64(0), BodyBytes: 1}, {TmpBytes: 1, BodyBytes: 1<<63 - 1}} {
		if invalid.fits(slot, true) || invalid.fits(slot, false) {
			t.Fatal(invalid)
		}
	}
}

type forbiddenStart struct {
	readGroup
	t *testing.T
}

func (g forbiddenStart) Start(context.Context) error {
	g.t.Error("started over-budget group")
	return ErrProtocol
}

func TestRejectBeforeNativeStart(t *testing.T) {
	w := &wire{ctx: t.Context(), out: make(chan *pb.AGSFrame, 8)}
	st := discovery()
	st.Limits = &pb.SessionLimits{MaxPushBytes: 4096}
	op := cgiOperation(t, st, w)
	pool := testNativePool()
	group := forbiddenStart{t: t}
	limits := ReadLimits{UID: 1000, GID: 1000, IDBytes: 4096, TmpBytes: pool.Reservation().TmpBytes + 1, BodyBytes: 4096}
	err := op.readHTTP(t.Context(), pool, group, limits, func(context.Context) (io.Closer, error) { t.Error("bound over-budget"); return nil, ErrProtocol }, func(context.Context, native.CGI, *filepipe.Endpoint, adapter.Launch, native.LaunchLimits, *os.File, *os.File) error {
		return nil
	})
	if err != ErrProtocol {
		t.Fatal(err)
	}
	st.HttpRequest = &pb.HttpRequestMeta{Method: "POST", Path: "/gs1/demo.git/git-receive-pack", HasBody: true, ContentLength: 4096, Headers: map[string]*pb.HeaderValues{"Content-Type": {Values: []string{"application/x-git-receive-pack-request"}}}}
	st.PushIntent = &pb.FrozenPushIntent{}
	limits.TmpBytes = pool.Reservation().TmpBytes
	err = op.pushHTTP(t.Context(), policy{"repo"}, pool, group, limits, func(context.Context, native.CGI, *filepipe.Endpoint, adapter.Launch, native.LaunchLimits, *os.File, *os.File, *receive.Gate) error {
		return nil
	})
	if err != ErrProtocol || len(w.out) != 0 {
		t.Fatal(err, len(w.out))
	}
}

func TestCGIPipeVerification(t *testing.T) {
	for _, mode := range []string{"none", "partial", "reader", "writer", "both-errors"} {
		t.Run(mode, func(t *testing.T) {
			base := readGroup{}
			if mode == "both-errors" {
				base.verify = io.ErrUnexpectedEOF
			}
			g := &cgiGroup{Group: base}
			err := testNativePool().Run(t.Context(), "tenant", g, func(context.Context) error {
				if mode == "none" {
					return nil
				}
				r, w, e := g.pipe()
				if e != nil {
					return e
				}
				t.Cleanup(func() { r.Close(); w.Close() })
				if mode != "reader" {
					r.Close()
				}
				if mode != "writer" && mode != "both-errors" {
					w.Close()
				}
				if mode == "partial" {
					return io.ErrClosedPipe
				}
				return nil
			})
			leak := mode == "reader" || mode == "writer" || mode == "both-errors"
			if errors.Is(err, native.ErrResidual) != leak || errors.Is(err, io.ErrUnexpectedEOF) != (mode == "both-errors") || errors.Is(err, io.ErrClosedPipe) != (mode == "partial") || (err == nil) != (mode == "none") {
				t.Fatal(err)
			}
		})
	}
}

func TestCGIPipeCancellation(t *testing.T) {
	op := cgiOperation(t, discovery(), nil)
	g := &cgiGroup{Group: readGroup{}}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	drained := make(chan struct{})
	err := op.pipeCGI(ctx, g, bytes.NewReader(nil), nil, func(r io.Reader) error {
		defer close(drained)
		_, e := io.Copy(io.Discard, r)
		return e
	}, func(active context.Context, in, out *os.File) error {
		cancel()
		// Keep the child end open until cancellation interrupts the reader.
		select {
		case <-drained:
			return active.Err()
		case <-time.After(2 * time.Second):
			return io.ErrNoProgress
		}
	})
	verify := g.Verify()
	if !errors.Is(err, context.Canceled) || errors.Is(err, io.ErrNoProgress) || !errors.Is(err, os.ErrClosed) || len(g.pipes) != 4 || verify != nil {
		t.Fatal(err, len(g.pipes), verify)
	}
}

type bindingClose func() error

func (f bindingClose) Close() error { return f() }

func TestSmartHTTPStartupLimits(t *testing.T) {
	slot := testNativePool().Reservation()
	limits := ReadLimits{UID: 1, GID: 1, IDBytes: 1, TmpBytes: 1, BodyBytes: 1}
	if !limits.SupportsSmartHTTP(slot) {
		t.Fatal("minimum identity")
	}
	for _, v := range []uint32{0, ^uint32(0)} {
		bad := limits
		bad.UID = v
		if bad.SupportsSmartHTTP(slot) {
			t.Fatal("uid", v)
		}
		bad = limits
		bad.GID = v
		if bad.SupportsSmartHTTP(slot) {
			t.Fatal("gid", v)
		}
	}
	for _, v := range []uint32{0, 1 << 31} {
		bad := limits
		bad.IDBytes = v
		if bad.SupportsSmartHTTP(slot) {
			t.Fatal("ID budget", v)
		}
	}
	limits.TmpBytes = slot.TmpBytes
	if !limits.fits(slot, false) || limits.SupportsSmartHTTP(slot) {
		t.Fatal("read-only budget")
	}
}

func diskHTTPPool(t *testing.T) *native.Pool {
	slot := testNativePool().Reservation()
	pool, err := native.NewDiskPool(slot, slot)
	if err != nil {
		t.Fatal(err)
	}
	return pool
}
