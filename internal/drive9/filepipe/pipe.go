// Package filepipe connects one FUSE adapter to one pre-bound repository.
// A private socket pair is inherited at launch. There is no listener,
// workspace selector, or ability to bind a repository on this channel.
package filepipe

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/repofs"
	"google.golang.org/protobuf/proto"
)

var ErrPipe = errors.New("invalid private file exchange")

const maxFrame = 512 << 10

// Ticket is passed to the adapter through a separate inherited descriptor.
// Never expose it to the Git child, argv, environment or logs.
type Ticket [32]byte

type Endpoint struct {
	files   repofs.Channel
	ticket  Ticket
	used    atomic.Bool
	mu      sync.Mutex
	handles map[uint64]bool
	idle    chan struct{}
}

func New(files repofs.Channel) (*Endpoint, Ticket, error) {
	if files == nil {
		return nil, Ticket{}, ErrPipe
	}
	var t Ticket
	rand.Read(t[:])
	return &Endpoint{files: files, ticket: t, handles: make(map[uint64]bool)}, t, nil
}

func write(w io.Writer, msg proto.Message) error {
	n := proto.Size(msg)
	if n < 1 || n > maxFrame {
		return ErrPipe
	}
	header := make([]byte, 4, n+4)
	binary.BigEndian.PutUint32(header, uint32(n))
	b, e := proto.MarshalOptions{}.MarshalAppend(header, msg)
	if e != nil {
		return e
	}
	sent, e := w.Write(b)
	if e == nil && sent != len(b) {
		return io.ErrShortWrite
	}
	return e
}
func read(r io.Reader, msg proto.Message) error {
	var hdr [4]byte
	if _, e := io.ReadFull(r, hdr[:]); e != nil {
		return e
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 || n > maxFrame {
		return ErrPipe
	}
	b := make([]byte, n)
	if _, e := io.ReadFull(r, b); e != nil {
		return e
	}
	return (proto.UnmarshalOptions{DiscardUnknown: true, RecursionLimit: 8}).Unmarshal(b, msg)
}

// Reference publication, recovery and administrative operations are
// deliberately absent. The repository supplies slot and mutation numbers.
func ordinary(q *pb.FsRequest) bool {
	if q == nil || q.Slot != 0 || q.MutSeq != 0 {
		return false
	}
	switch q.Op.(type) {
	case *pb.FsRequest_Open, *pb.FsRequest_Stat, *pb.FsRequest_ReadDir, *pb.FsRequest_ReadLink,
		*pb.FsRequest_ReadAt, *pb.FsRequest_WriteAt, *pb.FsRequest_Truncate, *pb.FsRequest_Mkdir,
		*pb.FsRequest_Link, *pb.FsRequest_Rename, *pb.FsRequest_Remove, *pb.FsRequest_Chmod,
		*pb.FsRequest_Utimes, *pb.FsRequest_Flush, *pb.FsRequest_Fsync, *pb.FsRequest_Close:
		m := q.ProtoReflect()
		field := m.WhichOneof(m.Descriptor().Oneofs().ByName("op"))
		return field != nil && m.Get(field).Message().IsValid()
	}
	return false
}

// TakeFS consumes the same single-use binding for a supervisor-owned disk copy.
func (p *Endpoint) TakeFS(ctx context.Context, t Ticket, frame int, writable bool) (*repofs.FS, error) {
	if p == nil || subtle.ConstantTimeCompare(t[:], p.ticket[:]) != 1 || !p.used.CompareAndSwap(false, true) {
		return nil, ErrPipe
	}
	return repofs.New(ctx, p.files, frame, writable)
}

func (p *Endpoint) Serve(ctx context.Context, c net.Conn) error {
	return p.ServeMonitored(ctx, c, func() {})
}

// ServeMonitored signals lost on transport failure even if a repository
// call is still draining. The callback must not block. ServeMonitored
// returns only after both the reader and the file call have terminated.
func (p *Endpoint) ServeMonitored(ctx context.Context, c net.Conn, lost context.CancelFunc) error {
	if c == nil {
		return ErrPipe
	}
	defer c.Close()
	if lost == nil || p == nil || p.files == nil || !p.used.CompareAndSwap(false, true) {
		return ErrPipe
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(context.Canceled)
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	var t Ticket
	if _, e := io.ReadFull(c, t[:]); e != nil || subtle.ConstantTimeCompare(t[:], p.ticket[:]) != 1 {
		return ErrPipe
	}
	requests := make(chan *pb.FsRequest, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			q := new(pb.FsRequest)
			if err := read(c, q); err != nil {
				cancel(err)
				lost()
				return
			}
			// Only one adapter call can be outstanding. Keep at most one
			// complete request queued, even if the peer violates serialization.
			select {
			case requests <- q:
			case <-ctx.Done():
				return
			default:
				cancel(ErrPipe)
				lost()
				return
			}
		}
	}()
	defer func() { cancel(context.Canceled); c.Close(); <-done }()
	for seq := uint64(1); seq != 0; seq++ {
		var q *pb.FsRequest
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case q = <-requests:
		}
		if !ordinary(q) || q.ReqSeq != seq {
			return ErrPipe
		}
		if e := ctx.Err(); e != nil {
			return e
		}
		q.ReqSeq = 0
		res, e := p.files.Call(ctx, q)
		if e != nil {
			return e
		}
		if res == nil || proto.Size(res) > maxFrame || len(res.RefStatuses) != 0 || res.Outcome != 0 || res.RepairedOperations != 0 || res.ImportedObjects != 0 || ctx.Err() != nil {
			return ErrPipe
		}
		if q.GetOpen() != nil && res.Errno == 0 && res.ErrorCode == "" {
			if err := p.opened(res.HandleId); err != nil {
				return err
			}
		}
		out := proto.Clone(res).(*pb.FsResponse)
		out.ReqSeq = seq
		out.MutSeq = 0
		out.Message = ""
		out.ProtoReflect().SetUnknown(nil)
		if e = write(c, out); e != nil {
			return e
		}
		if closeOp := q.GetClose(); closeOp != nil {
			if res.Errno != 0 || res.ErrorCode != "" || !p.released(closeOp.HandleId) {
				return ErrPipe
			}
		}
	}
	return ErrPipe
}

type Client struct {
	conn   net.Conn
	ticket Ticket
	turn   chan struct{}
	seq    uint64
}

func Connect(c net.Conn, t Ticket) (*Client, error) {
	if c == nil || t == (Ticket{}) {
		return nil, ErrPipe
	}
	return &Client{conn: c, ticket: t, turn: make(chan struct{}, 1)}, nil
}
func (c *Client) Close() error { return c.conn.Close() }

func (c *Client) Call(ctx context.Context, q *pb.FsRequest) (*pb.FsResponse, error) {
	if !ordinary(q) || q.ReqSeq != 0 || proto.Size(q) > maxFrame || c == nil || c.conn == nil {
		return nil, ErrPipe
	}
	select {
	case c.turn <- struct{}{}:
		defer func() { <-c.turn }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	if c.seq == 0 {
		n, e := c.conn.Write(c.ticket[:])
		if e != nil || n != len(c.ticket) {
			c.Close()
			return nil, ErrPipe
		}
	}
	c.seq++
	req := proto.Clone(q).(*pb.FsRequest)
	req.ReqSeq = c.seq
	if e := write(c.conn, req); e != nil {
		c.Close()
		return nil, e
	}
	var res pb.FsResponse
	if e := read(c.conn, &res); e != nil {
		c.Close()
		return nil, e
	}
	if !stop() || res.ReqSeq != c.seq || res.MutSeq != 0 || ctx.Err() != nil {
		c.Close()
		return nil, ErrPipe
	}
	res.ReqSeq = 0
	return &res, nil
}

func (p *Endpoint) opened(id uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if id == 0 || p.handles[id] {
		return ErrPipe
	}
	if len(p.handles) == 0 {
		p.idle = make(chan struct{})
	}
	p.handles[id] = true
	return nil
}

func (p *Endpoint) released(id uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.handles[id] {
		return false
	}
	delete(p.handles, id)
	if len(p.handles) == 0 {
		close(p.idle)
		p.idle = nil
	}
	return true
}

// WaitReleased runs after Git exits. FUSE may still be delivering Release
// for files Git closed. Keep the adapter alive until their replies are sent.
func (p *Endpoint) WaitReleased(ctx context.Context, lost <-chan struct{}) error {
	p.mu.Lock()
	idle := p.idle
	p.mu.Unlock()
	if idle == nil {
		return nil
	}
	select {
	case <-idle:
		return nil
	case <-lost:
		return ErrPipe
	case <-ctx.Done():
		return ctx.Err()
	}
}
