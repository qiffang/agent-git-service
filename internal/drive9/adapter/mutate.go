package adapter

import (
	"context"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

func (n *node) child(ctx context.Context, name string) (string, syscall.Errno) {
	if !n.tree.writable {
		return "", syscall.EROFS
	}
	if n.kind != pb.NodeKind_NODE_KIND_DIR {
		return "", syscall.ENOTDIR
	}
	p, _, e := n.checked(ctx)
	if e != 0 {
		return "", e
	}
	return childPath(p, name)
}

func (t *tree) open(ctx context.Context, p, id string, flags, mode uint32, create bool) (*handle, *pb.FileAttr, syscall.Errno) {
	op := &pb.FsOpenOp{RelPath: p, Create: create, Exclusive: flags&syscall.O_EXCL != 0, Trunc: flags&syscall.O_TRUNC != 0, Mode: mode & 0777}
	switch flags & syscall.O_ACCMODE {
	case syscall.O_RDONLY:
		op.Flags = pb.OpenFlags_OPEN_RDONLY
	case syscall.O_WRONLY:
		op.Flags = pb.OpenFlags_OPEN_WRONLY
	case syscall.O_RDWR:
		op.Flags = pb.OpenFlags_OPEN_RDWR
	default:
		return nil, nil, syscall.EINVAL
	}
	if !create && (op.Exclusive || flags&syscall.O_CREAT != 0) || op.Trunc && op.Flags == pb.OpenFlags_OPEN_RDONLY {
		return nil, nil, syscall.EINVAL
	}
	if !t.writable && (create || op.Flags != pb.OpenFlags_OPEN_RDONLY) {
		return nil, nil, syscall.EROFS
	}
	r, e := t.call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Open{Open: op}})
	if e != 0 {
		return nil, nil, e
	}
	if r.HandleId == 0 {
		return nil, nil, syscall.EIO
	}
	if create {
		id = r.Attr.GetLocalNodeId()
	}
	h := &handle{s: t.stream, id: r.HandleId, nodeID: id, read: op.Flags != pb.OpenFlags_OPEN_WRONLY, write: op.Flags != pb.OpenFlags_OPEN_RDONLY, appendMode: flags&syscall.O_APPEND != 0}
	if fillAttr(r.Attr, id, pb.NodeKind_NODE_KIND_FILE, &fuse.Attr{}) != 0 {
		h.Release(ctx)
		return nil, nil, syscall.EIO
	}
	return h, r.Attr, 0
}

func (n *node) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	if !n.tree.writable && flags&(syscall.O_ACCMODE|syscall.O_CREAT|syscall.O_TRUNC|syscall.O_APPEND) != 0 {
		return nil, 0, syscall.EROFS
	}
	n.tree.mu.Lock()
	defer n.tree.mu.Unlock()
	p, _, e := n.checked(ctx)
	if e != 0 {
		return nil, 0, e
	}
	h, _, e := n.tree.open(ctx, p, n.id, flags, 0, false)
	if e != 0 {
		return nil, 0, e
	}
	return h, 0, 0
}

func (n *node) entry(ctx context.Context, a *pb.FileAttr, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	v, e := n.tree.stable(a, &out.Attr)
	if e != 0 {
		return nil, e
	}
	return n.NewInode(ctx, &node{tree: n.tree, id: a.LocalNodeId, kind: a.Kind}, v), 0
}

func (n *node) Create(ctx context.Context, name string, flags, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	n.tree.mu.Lock()
	defer n.tree.mu.Unlock()
	p, e := n.child(ctx, name)
	if e != 0 {
		return nil, nil, 0, e
	}
	h, a, e := n.tree.open(ctx, p, "", flags, mode, true)
	if e != 0 {
		return nil, nil, 0, e
	}
	child, e := n.entry(ctx, a, out)
	if e != 0 {
		h.Release(ctx)
		return nil, nil, 0, e
	}
	return child, h, 0, 0
}

func (n *node) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	n.tree.mu.Lock()
	defer n.tree.mu.Unlock()
	p, e := n.child(ctx, name)
	if e != 0 {
		return nil, e
	}
	r, e := n.tree.call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Mkdir{Mkdir: &pb.FsMkdirOp{RelPath: p, Mode: mode & 0777}}})
	if e != 0 {
		return nil, e
	}
	if r.Attr.GetKind() != pb.NodeKind_NODE_KIND_DIR {
		return nil, syscall.EIO
	}
	return n.entry(ctx, r.Attr, out)
}

func (n *node) Link(ctx context.Context, target fs.InodeEmbedder, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	src, ok := target.(*node)
	if !ok || src == nil || src.tree != n.tree {
		return nil, syscall.EXDEV
	}
	if src.kind != pb.NodeKind_NODE_KIND_FILE {
		return nil, syscall.EPERM
	}
	n.tree.mu.Lock()
	defer n.tree.mu.Unlock()
	dst, e := n.child(ctx, name)
	if e != 0 {
		return nil, e
	}
	old, _, e := src.checked(ctx)
	if e != 0 {
		return nil, e
	}
	r, e := n.tree.call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Link{Link: &pb.FsLinkOp{OldRelPath: old, NewRelPath: dst}}})
	if e != 0 {
		return nil, e
	}
	if r.Attr.GetLocalNodeId() != src.id || r.Attr.GetKind() != src.kind {
		return nil, syscall.EIO
	}
	return n.entry(ctx, r.Attr, out)
}

func (n *node) Rename(ctx context.Context, name string, parent fs.InodeEmbedder, next string, flags uint32) syscall.Errno {
	dst, ok := parent.(*node)
	if !ok || dst == nil || dst.tree != n.tree {
		return syscall.EXDEV
	}
	const noReplace = 1
	if flags & ^uint32(noReplace) != 0 {
		return syscall.ENOTSUP
	}
	n.tree.mu.Lock()
	defer n.tree.mu.Unlock()
	old, e := n.child(ctx, name)
	if e != 0 {
		return e
	}
	p, e := dst.child(ctx, next)
	if e != 0 {
		return e
	}
	_, e = n.tree.call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Rename{Rename: &pb.FsRenameOp{OldRelPath: old, NewRelPath: p, NoReplace: flags == noReplace}}})
	return e
}

func (n *node) Unlink(ctx context.Context, name string) syscall.Errno {
	return n.remove(ctx, name, false)
}
func (n *node) Rmdir(ctx context.Context, name string) syscall.Errno {
	return n.remove(ctx, name, true)
}
func (n *node) remove(ctx context.Context, name string, dir bool) syscall.Errno {
	n.tree.mu.Lock()
	defer n.tree.mu.Unlock()
	p, e := n.child(ctx, name)
	if e != 0 {
		return e
	}
	_, e = n.tree.call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Remove{Remove: &pb.FsRemoveOp{RelPath: p, Directory: dir}}})
	return e
}

var (
	_ fs.NodeCreater  = (*node)(nil)
	_ fs.NodeMkdirer  = (*node)(nil)
	_ fs.NodeLinker   = (*node)(nil)
	_ fs.NodeRenamer  = (*node)(nil)
	_ fs.NodeUnlinker = (*node)(nil)
	_ fs.NodeRmdirer  = (*node)(nil)
)
