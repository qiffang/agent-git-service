package adapter

import (
	"context"
	"math"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

var _ fs.NodeSetattrer = (*node)(nil)

func (n *node) Setattr(ctx context.Context, f fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if !n.tree.writable {
		return syscall.EROFS
	}
	size, resize := in.GetSize()
	mode, chmod := in.GetMode()
	mt, utimes := in.GetMTime()
	if resize && size > math.MaxInt64 {
		return syscall.EFBIG
	}
	if resize && n.kind == pb.NodeKind_NODE_KIND_DIR {
		return syscall.EISDIR
	}
	if in.Valid&(fuse.FATTR_UID|fuse.FATTR_GID) != 0 {
		return syscall.EPERM
	}
	if !resize && !chmod && !utimes {
		return syscall.ENOTSUP
	}
	if utimes && f != nil {
		return syscall.ENOTSUP
	} // FsUtimes has no handle selector.
	if in.Valid&fuse.FATTR_FH != 0 && f == nil {
		return syscall.EBADF
	}
	n.tree.mu.Lock()
	defer n.tree.mu.Unlock()
	var id uint64
	var p string
	if f != nil {
		h, ok := f.(*handle)
		if !ok || h == nil || h.s != n.tree.stream || h.nodeID != n.id {
			return syscall.EBADF
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.id == 0 || resize && !h.write {
			return syscall.EBADF
		}
		if h.sticky != 0 {
			return h.sticky
		}
		id = h.id
	} else {
		var e syscall.Errno
		p, _, e = n.checked(ctx)
		if e != 0 {
			return e
		}
	}
	apply := func(q *pb.FsRequest) syscall.Errno {
		r, e := n.tree.call(ctx, q)
		if e != 0 {
			return e
		}
		return fillAttr(r.Attr, n.id, n.kind, &out.Attr)
	}
	if resize {
		e := apply(&pb.FsRequest{Op: &pb.FsRequest_Truncate{Truncate: &pb.FsTruncateOp{HandleId: id, RelPath: p, Size: int64(size)}}})
		if e != 0 {
			return e
		}
	}
	if chmod {
		e := apply(&pb.FsRequest{Op: &pb.FsRequest_Chmod{Chmod: &pb.FsChmodOp{HandleId: id, RelPath: p, Mode: mode & 0777}}})
		if e != 0 {
			return e
		}
	}
	if utimes {
		return apply(&pb.FsRequest{Op: &pb.FsRequest_Utimes{Utimes: &pb.FsUtimesOp{RelPath: p, MtimeMs: mt.UnixMilli()}}})
	}
	return 0
}
