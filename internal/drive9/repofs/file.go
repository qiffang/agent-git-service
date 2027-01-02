package repofs

import (
	"errors"
	"io"
	"math"
	"os"
	"sync"
	"syscall"

	"github.com/go-git/go-billy/v5"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

type file struct {
	mu                      sync.Mutex
	fs                      *FS
	name                    string
	id                      uint64
	off                     int64
	read, write, appendMode bool
	sticky                  error
}

func (h *file) Name() string  { return h.name }
func (h *file) Lock() error   { return billy.ErrNotSupported }
func (h *file) Unlock() error { return billy.ErrNotSupported }
func (h *file) readAt(b []byte, off int64) (int, error) {
	if h.id == 0 {
		return 0, os.ErrClosed
	}
	if !h.read {
		return 0, os.ErrPermission
	}
	if off < 0 || int64(len(b)) > math.MaxInt64-off {
		return 0, os.ErrInvalid
	}
	n := 0
	for n < len(b) {
		size := min(len(b)-n, h.fs.frame)
		r, e := h.fs.call(&pb.FsRequest{Op: &pb.FsRequest_ReadAt{ReadAt: &pb.FsReadAtOp{HandleId: h.id, Offset: off + int64(n), Length: uint32(size)}}})
		if e != nil {
			return n, e
		}
		if len(r.Data) > size || len(r.Data) == 0 && !r.Eof {
			return n, syscall.EIO
		}
		n += copy(b[n:], r.Data)
		if r.Eof && n < len(b) {
			return n, io.EOF
		}
	}
	return n, nil
}
func (h *file) ReadAt(b []byte, off int64) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.readAt(b, off)
}
func (h *file) Read(b []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	n, e := h.readAt(b, h.off)
	h.off += int64(n)
	return n, e
}
func (h *file) Write(b []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.id == 0 {
		return 0, os.ErrClosed
	}
	if !h.write {
		return 0, os.ErrPermission
	}
	if h.sticky != nil {
		return 0, h.sticky
	}
	if !h.appendMode && int64(len(b)) > math.MaxInt64-h.off {
		return 0, os.ErrInvalid
	}
	n := 0
	for n < len(b) {
		size := min(len(b)-n, h.fs.frame)
		offset := h.off
		if h.appendMode {
			offset = 0
		}
		r, e := h.fs.call(&pb.FsRequest{Op: &pb.FsRequest_WriteAt{WriteAt: &pb.FsWriteAtOp{HandleId: h.id, Offset: offset, Data: append([]byte(nil), b[n:n+size]...), Append: h.appendMode}}})
		if e != nil {
			h.sticky = e
			return n, e
		}
		if r.BytesWritten < 0 || r.BytesWritten > int64(size) {
			h.sticky = syscall.EIO
			return n, h.sticky
		}
		if h.appendMode {
			if r.PinnedOffset < 0 || r.PinnedOffset > math.MaxInt64-r.BytesWritten {
				h.sticky = syscall.EIO
				return n, h.sticky
			}
			h.off = r.PinnedOffset
		}
		h.off += r.BytesWritten
		n += int(r.BytesWritten)
		if r.BytesWritten != int64(size) {
			h.sticky = io.ErrShortWrite
			return n, h.sticky
		}
	}
	return n, nil
}
func (h *file) Seek(off int64, whence int) (int64, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.id == 0 {
		return 0, os.ErrClosed
	}
	var base int64
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		base = h.off
	case io.SeekEnd:
		r, e := h.fs.call(&pb.FsRequest{Op: &pb.FsRequest_Stat{Stat: &pb.FsStatOp{HandleId: h.id}}})
		if e != nil {
			return 0, e
		}
		if r.Attr == nil || r.Attr.Size < 0 {
			return 0, syscall.EIO
		}
		base = r.Attr.Size
	default:
		return 0, os.ErrInvalid
	}
	if off < -base || off > math.MaxInt64-base {
		return 0, os.ErrInvalid
	}
	h.off = base + off
	return h.off, nil
}
func (h *file) Truncate(size int64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.id == 0 {
		return os.ErrClosed
	}
	if !h.write {
		return os.ErrPermission
	}
	if size < 0 {
		return os.ErrInvalid
	}
	if h.sticky != nil {
		return h.sticky
	}
	_, h.sticky = h.fs.call(&pb.FsRequest{Op: &pb.FsRequest_Truncate{Truncate: &pb.FsTruncateOp{HandleId: h.id, Size: size}}})
	return h.sticky
}
func (h *file) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.id == 0 {
		return os.ErrClosed
	}
	var flush, syncErr error
	if h.write {
		_, flush = h.fs.call(&pb.FsRequest{Op: &pb.FsRequest_Flush{Flush: &pb.FsFlushOp{HandleId: h.id}}})
		_, syncErr = h.fs.call(&pb.FsRequest{Op: &pb.FsRequest_Fsync{Fsync: &pb.FsFsyncOp{HandleId: h.id}}})
	}
	_, e := h.fs.call(&pb.FsRequest{Op: &pb.FsRequest_Close{Close: &pb.FsCloseOp{HandleId: h.id}}})
	h.id = 0
	return errors.Join(h.sticky, flush, syncErr, e)
}
