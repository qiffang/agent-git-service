// Package gateway terminates an authenticated, single-operation AGS stream.
package gateway

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

var ErrProtocol = errors.New("invalid Drive9 stream")

type stream interface {
	Send(*pb.AGSFrame) error
	Recv() (*pb.ServerFrame, error)
}

type mux struct {
	publishStarted atomic.Bool

	ended     atomic.Bool
	expected  atomic.Uint64
	bindMu    sync.Mutex
	bound     [3]*repository
	lastID    string
	ending    bool
	ctx       context.Context
	cancel    context.CancelCauseFunc
	wire      stream
	frame     int
	sendMu    sync.Mutex
	seq, mut  uint64
	credit    atomic.Int32
	chunks    chan *pb.HttpBodyChunk
	replies   chan *pb.ServerFrame
	serial    chan struct{}
	readMu    sync.Mutex
	pending   []byte
	eof       bool
	remaining int64
	limit     int64
	check     func(context.Context, bool) error
}

func validLimits(meta *pb.HttpRequestMeta, limits *pb.SessionLimits) bool {
	if meta == nil || limits == nil || limits.MaxFrameBytes == 0 || limits.MaxFrameBytes > 256<<10 || limits.MaxInflightOps < 1 || limits.MaxInflightOps > 8 {
		return false
	}
	if meta.ContentLength < -1 || limits.MaxPushBytes < 0 || meta.ContentLength > limits.MaxPushBytes {
		return false
	}
	if meta.HasBody {
		return limits.MaxPushBytes > 0
	}
	return meta.ContentLength <= 0
}

func newMux(parent context.Context, s stream, meta *pb.HttpRequestMeta, limits *pb.SessionLimits, check func(context.Context, bool) error) (*mux, error) {
	if s == nil || check == nil || !validLimits(meta, limits) {
		return nil, ErrProtocol
	}
	ctx, cancel := context.WithCancelCause(parent)
	m := &mux{ctx: ctx, cancel: cancel, wire: s, frame: int(limits.MaxFrameBytes), remaining: meta.ContentLength, limit: limits.MaxPushBytes, check: check, chunks: make(chan *pb.HttpBodyChunk, 4), replies: make(chan *pb.ServerFrame, 1), serial: make(chan struct{}, 1), eof: !meta.HasBody}

	if meta.HasBody {
		if err := m.grant(4); err != nil {
			cancel(err)
			return nil, err
		}
	}
	go m.pump()
	return m, nil
}

func (m *mux) guard() error { return m.authorize(false) }
func (m *mux) authorize(fresh bool) error {
	if err := context.Cause(m.ctx); err != nil {
		return err
	}
	if err := m.check(m.ctx, fresh); err != nil {
		m.cancel(err)
		return context.Cause(m.ctx)
	}
	return context.Cause(m.ctx)
}

func (m *mux) send(f *pb.AGSFrame) error {
	m.sendMu.Lock()
	defer m.sendMu.Unlock()
	fresh := f.GetBindRepo() != nil || f.GetFsRequest().GetPublishRefs() != nil || f.GetHttpResponseHead() != nil
	if err := m.authorize(fresh); err != nil {
		return err
	}
	// Once dispatched, cancellation may race Send even when no reply arrives.
	if f.GetFsRequest().GetPublishRefs() != nil {
		m.publishStarted.Store(true)
	}
	err := dispatchFrame(m.ctx, m.wire, f)
	if err != nil {
		m.cancel(err)
	}
	return err
}

func (m *mux) grant(n int32) error {
	m.credit.Add(n)
	return m.send(&pb.AGSFrame{Payload: &pb.AGSFrame_HttpBodyCredit{HttpBodyCredit: &pb.HttpBodyCredit{Chunks: uint32(n)}}})
}

func (m *mux) pump() {
	defer m.cancel(ErrProtocol)

	for m.ctx.Err() == nil {
		f, e := m.wire.Recv()
		if e != nil || f == nil {
			return
		}
		switch {
		case f.GetCancel() != nil:
			m.cancel(context.Canceled)
			return
		case f.GetHttpBody() != nil:
			b := f.GetHttpBody()
			if m.ended.Load() || m.credit.Add(-1) < 0 || len(b.Data) > m.frame || len(b.Data) == 0 && !b.Eof {
				return
			}
			m.ended.Store(b.Eof)
			select {
			case m.chunks <- b:
			default:
				return
			}
		case f.GetFsResponse() != nil || f.GetBindRepoResponse() != nil:
			seq := f.GetFsResponse().GetReqSeq()
			if f.GetBindRepoResponse() != nil {
				seq = f.GetBindRepoResponse().ReqSeq
			}
			if seq == 0 || !m.expected.CompareAndSwap(seq, 0) {
				return
			}
			select {
			case m.replies <- f:
			default:
				return
			}
		default:
			return
		}
	}
}

func (m *mux) Read(dst []byte) (int, error) {
	return m.read(dst, false)
}

// For bounded REST reads, filling the final byte means overflow. Do not
// replenish frame credit when that byte consumes the last pending chunk.
func (m *mux) read(dst []byte, bounded bool) (int, error) {
	m.readMu.Lock()
	defer m.readMu.Unlock()
	if err := m.guard(); err != nil {
		return 0, err
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if len(m.pending) == 0 {
		if m.eof {
			return 0, io.EOF
		}
		select {
		case <-m.ctx.Done():
			return 0, context.Cause(m.ctx)
		case b := <-m.chunks:
			n := int64(len(b.Data))
			if n > m.limit || m.remaining >= 0 && (n > m.remaining || b.Eof && n != m.remaining) {
				m.cancel(ErrProtocol)
				return 0, ErrProtocol
			}
			m.limit -= n
			if m.remaining >= 0 {
				m.remaining -= n
			}
			m.pending = b.Data
			m.eof = b.Eof
		}
	}
	if err := m.guard(); err != nil {
		return 0, err
	}
	if len(m.pending) == 0 {
		return 0, io.EOF
	}
	n := copy(dst, m.pending)
	m.pending = m.pending[n:]
	if len(m.pending) == 0 && !m.ended.Load() && (!bounded || n < len(dst)) {
		if e := m.grant(1); e != nil {
			return n, e
		}
	}
	return n, nil
}

// Serialize operations to preserve mutation ordering. Body and cancellation
// frames use independent paths and never wait for a pending filesystem reply.
func (m *mux) exchange(ctx context.Context, build func(uint64) *pb.AGSFrame) (*pb.ServerFrame, error) {
	select {
	case m.serial <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-m.ctx.Done():
		return nil, context.Cause(m.ctx)
	}
	defer func() { <-m.serial }()
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	// Once a request can reach the wire, losing its caller invalidates
	// the whole stream, including a sender blocked in gRPC flow control.
	stop := context.AfterFunc(ctx, func() { m.cancel(context.Cause(ctx)) })
	defer stop()
	m.seq++
	req := build(m.seq)
	m.expected.Store(m.seq)
	if e := m.send(req); e != nil {
		return nil, e
	}
	select {
	case <-ctx.Done():
		m.cancel(ctx.Err())
		return nil, ctx.Err()
	case <-m.ctx.Done():
		return nil, context.Cause(m.ctx)
	case r := <-m.replies:
		if err := ctx.Err(); err != nil {
			m.cancel(err)
			return nil, err
		}
		if err := m.guard(); err != nil {
			return nil, err
		}
		if req.GetBindRepo() != nil {
			if r.GetBindRepoResponse() == nil || r.GetBindRepoResponse().ReqSeq != m.seq || r.GetBindRepoResponse().Slot != req.GetBindRepo().Slot {
				m.cancel(ErrProtocol)
				return nil, ErrProtocol
			}
		} else if r.GetFsResponse() == nil || r.GetFsResponse().ReqSeq != m.seq || r.GetFsResponse().MutSeq != req.GetFsRequest().MutSeq {
			m.cancel(ErrProtocol)
			return nil, ErrProtocol
		}
		return r, nil
	}
}

// gRPC releases a blocked Send when Handle returns. Only one send may
// be active and cancellation permanently disables subsequent sends.
func sendFrame(ctx context.Context, w stream, f *pb.AGSFrame) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return dispatchFrame(ctx, w, f)
}
func dispatchFrame(ctx context.Context, w stream, f *pb.AGSFrame) error {
	done := make(chan error, 1)
	go func() { done <- w.Send(f) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}
