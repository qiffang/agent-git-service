// Package adapter translates go-fuse callbacks to a private file channel.
package adapter

import (
	"context"
	"math"
	"sync"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/repofs"
)

type stream struct {
	files repofs.Channel
	frame int
}

func (s *stream) call(ctx context.Context, req *pb.FsRequest) (*pb.FsResponse, syscall.Errno) {
	if ctx.Err() != nil {
		return nil, syscall.EINTR
	}
	res, err := s.files.Call(ctx, req)
	if err != nil || res == nil || ctx.Err() != nil {
		return nil, syscall.EIO
	}
	if res.Errno != 0 {
		// The deployed adapter is Linux. Never forward arbitrary protocol values.
		if res.Errno < 1 || res.Errno > 133 {
			return nil, syscall.EIO
		}
		return nil, syscall.Errno(res.Errno)
	}
	if res.ErrorCode != "" {
		return nil, syscall.EIO
	}
	return res, 0
}

type handle struct {
	mu                      sync.Mutex
	s                       *stream
	id                      uint64
	nodeID                  string
	read, write, appendMode bool
	sticky                  syscall.Errno
}

var (
	_ fs.FileReader   = (*handle)(nil)
	_ fs.FileWriter   = (*handle)(nil)
	_ fs.FileFlusher  = (*handle)(nil)
	_ fs.FileFsyncer  = (*handle)(nil)
	_ fs.FileReleaser = (*handle)(nil)
)

func (h *handle) Read(ctx context.Context, dst []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.id == 0 || !h.read {
		return nil, syscall.EBADF
	}
	if off < 0 || int64(len(dst)) > math.MaxInt64-off {
		return nil, syscall.EINVAL
	}
	n := 0
	for n < len(dst) {
		size := min(len(dst)-n, h.s.frame)
		op := &pb.FsReadAtOp{HandleId: h.id, Offset: off + int64(n), Length: uint32(size)}
		r, e := h.s.call(ctx, &pb.FsRequest{Op: &pb.FsRequest_ReadAt{ReadAt: op}})
		if e != 0 {
			return nil, e
		}
		if len(r.Data) > size || len(r.Data) == 0 && !r.Eof {
			return nil, syscall.EIO
		}
		n += copy(dst[n:], r.Data)
		if r.Eof {
			break
		}
	}
	return fuse.ReadResultData(dst[:n]), 0
}

func (h *handle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.id == 0 || !h.write {
		return 0, syscall.EBADF
	}
	if h.sticky != 0 {
		return 0, h.sticky
	}
	if off < 0 || int64(len(data)) > math.MaxInt64-off || len(data) > h.s.frame {
		return 0, syscall.EINVAL
	}
	if len(data) == 0 {
		return 0, 0
	}
	// Mount MaxWrite is limited to the negotiated frame. Keep each append atomic.
	if h.appendMode {
		off = 0
	}
	op := &pb.FsWriteAtOp{HandleId: h.id, Offset: off, Data: data, Append: h.appendMode}
	r, e := h.s.call(ctx, &pb.FsRequest{Op: &pb.FsRequest_WriteAt{WriteAt: op}})
	if e == 0 && (r.BytesWritten != int64(len(data)) || h.appendMode && (r.PinnedOffset < 0 || r.PinnedOffset > math.MaxInt64-r.BytesWritten)) {
		e = syscall.EIO
	}
	if e != 0 {
		h.sticky = e
		return 0, e
	}
	return uint32(len(data)), 0
}

func (h *handle) Flush(ctx context.Context) syscall.Errno {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sync(ctx, &pb.FsRequest{Op: &pb.FsRequest_Flush{Flush: &pb.FsFlushOp{HandleId: h.id}}})
}
func (h *handle) Fsync(ctx context.Context, _ uint32) syscall.Errno {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sync(ctx, &pb.FsRequest{Op: &pb.FsRequest_Fsync{Fsync: &pb.FsFsyncOp{HandleId: h.id}}})
}
func (h *handle) Release(ctx context.Context) syscall.Errno {
	h.mu.Lock()
	defer h.mu.Unlock()
	e := h.sync(ctx, &pb.FsRequest{Op: &pb.FsRequest_Close{Close: &pb.FsCloseOp{HandleId: h.id}}})
	h.id = 0
	return e
}
func (h *handle) sync(ctx context.Context, q *pb.FsRequest) syscall.Errno {
	if h.id == 0 {
		return syscall.EBADF
	}
	_, e := h.s.call(ctx, q)
	if h.sticky == 0 {
		h.sticky = e
	}
	return h.sticky
}
