package adapter

import (
	"context"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

var _ fs.FileGetattrer = (*handle)(nil)

// Keep the file identity fixed even if the original path now names a
// different object. The bridge fills Ino from the inode's StableAttr.
func (h *handle) Getattr(ctx context.Context, out *fuse.AttrOut) syscall.Errno {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.id == 0 {
		return syscall.EBADF
	}
	r, e := h.s.call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Stat{Stat: &pb.FsStatOp{HandleId: h.id}}})
	if e != 0 {
		return e
	}
	return fillAttr(r.Attr, h.nodeID, pb.NodeKind_NODE_KIND_FILE, &out.Attr)
}

func fillAttr(a *pb.FileAttr, id string, kind pb.NodeKind, out *fuse.Attr) syscall.Errno {
	if a == nil || id == "" || a.LocalNodeId != id || a.Kind != kind || a.Size < 0 {
		return syscall.EIO
	}
	var mode uint32
	switch kind {
	case pb.NodeKind_NODE_KIND_FILE:
		mode = syscall.S_IFREG
	case pb.NodeKind_NODE_KIND_DIR:
		mode = syscall.S_IFDIR
	default:
		return syscall.EIO
	}
	m, c := time.UnixMilli(a.MtimeMs), time.UnixMilli(a.CtimeMs)
	*out = fuse.Attr{Mode: mode | a.Mode&0777, Nlink: a.Nlink, Size: uint64(a.Size)}
	out.SetTimes(nil, &m, &c)
	return 0
}
