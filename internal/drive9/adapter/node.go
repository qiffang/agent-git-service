package adapter

import (
	"context"
	"io/fs"
	"path"
	"strings"
	"sync"
	"syscall"

	gofs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/repofs"
)

type tree struct {
	*stream
	mu      sync.Mutex
	root    *node
	idBytes int
	ids     map[string]gofs.StableAttr
}

type node struct {
	gofs.Inode
	tree *tree
	id   string
	kind pb.NodeKind
}

var (
	_ gofs.NodeLookuper  = (*node)(nil)
	_ gofs.NodeGetattrer = (*node)(nil)
	_ gofs.NodeReaddirer = (*node)(nil)
	_ gofs.NodeOpener    = (*node)(nil)
)

// NewRoot reads the root identity from the same pre-bound stream used by
// every callback. Inode numbers have no meaning outside this mount.
func NewRoot(ctx context.Context, files repofs.Channel, frame, idBytes int) (gofs.InodeEmbedder, error) {
	if idBytes < 1 || files == nil || frame < 1 || frame > 256<<10 {
		return nil, syscall.EINVAL
	}
	t := &tree{stream: &stream{files: files, frame: frame}}
	a, e := t.stat(ctx, "")
	if e != 0 {
		return nil, e
	}
	if fillAttr(a, a.GetLocalNodeId(), pb.NodeKind_NODE_KIND_DIR, &fuse.Attr{}) != 0 {
		return nil, syscall.EIO
	}
	if len(a.LocalNodeId) > idBytes {
		return nil, syscall.ENOMEM
	}
	t.idBytes = idBytes - len(a.LocalNodeId)
	t.root = &node{tree: t, id: a.LocalNodeId, kind: a.Kind}
	t.ids = map[string]gofs.StableAttr{a.LocalNodeId: {Mode: syscall.S_IFDIR, Ino: 1}}
	return t.root, nil
}

func (t *tree) stat(ctx context.Context, p string) (*pb.FileAttr, syscall.Errno) {
	r, e := t.call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Stat{Stat: &pb.FsStatOp{RelPath: p}}})
	if e != 0 {
		return nil, e
	}
	if r.Attr == nil {
		return nil, syscall.EIO
	}
	return r.Attr, 0
}

func childPath(parent, name string) (string, syscall.Errno) {
	if !fs.ValidPath(name) || name == "." || strings.ContainsAny(name, "/\\\x00") {
		return "", syscall.EINVAL
	}
	p := path.Join(parent, name)
	if len(name) > 255 || len(p) > 1024 {
		return "", syscall.ENAMETOOLONG
	}
	return p, 0
}

// Resolve live parents without go-fuse's synthetic orphan pathname.
func (n *node) rel() (string, syscall.Errno) {
	p := ""
	for cur := &n.Inode; cur != &n.tree.root.Inode; {
		name, parent := cur.Parent()
		if parent == nil {
			return "", syscall.ESTALE
		}
		if _, e := childPath("", name); e != 0 {
			return "", e
		}
		p = path.Join(name, p)
		if len(p) > 1024 {
			return "", syscall.ENAMETOOLONG
		}
		cur = parent
	}
	return p, 0
}

func (n *node) checked(ctx context.Context) (string, *pb.FileAttr, syscall.Errno) {
	p, e := n.rel()
	if e != 0 {
		return "", nil, e
	}
	a, e := n.tree.stat(ctx, p)
	if e != 0 {
		return "", nil, e
	}
	if a.LocalNodeId != n.id || a.Kind != n.kind {
		return "", nil, syscall.ESTALE
	}
	return p, a, 0
}

func (n *node) Getattr(ctx context.Context, f gofs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	if f != nil {
		h, ok := f.(*handle)
		if !ok || h == nil || h.s != n.tree.stream || h.nodeID != n.id {
			return syscall.EBADF
		}
		return h.Getattr(ctx, out)
	}
	n.tree.mu.Lock()
	defer n.tree.mu.Unlock()
	_, a, e := n.checked(ctx)
	if e != 0 {
		return e
	}
	return fillAttr(a, n.id, n.kind, &out.Attr)
}

// The caller holds tree.mu. Never merge objects based on a truncated token.
func (t *tree) stable(a *pb.FileAttr, out *fuse.Attr) (gofs.StableAttr, syscall.Errno) {
	if e := fillAttr(a, a.GetLocalNodeId(), a.GetKind(), out); e != 0 {
		return gofs.StableAttr{}, e
	}
	mode := out.Mode & syscall.S_IFMT
	key := a.LocalNodeId
	v, ok := t.ids[key]
	if ok {
		if v.Ino == 1 || v.Mode != mode {
			return gofs.StableAttr{}, syscall.EIO
		}
		return v, 0
	}
	if len(key) > t.idBytes {
		return gofs.StableAttr{}, syscall.ENOMEM
	}
	t.idBytes -= len(key)
	v = gofs.StableAttr{Mode: mode, Ino: uint64(len(t.ids)) + 1}
	t.ids[key] = v
	return v, 0
}

func (n *node) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*gofs.Inode, syscall.Errno) {
	n.tree.mu.Lock()
	defer n.tree.mu.Unlock()
	parent, _, e := n.checked(ctx)
	if e != 0 {
		return nil, e
	}
	p, e := childPath(parent, name)
	if e != 0 {
		return nil, e
	}
	a, e := n.tree.stat(ctx, p)
	if e != 0 {
		return nil, e
	}
	v, e := n.tree.stable(a, &out.Attr)
	if e != 0 {
		return nil, e
	}
	return n.NewInode(ctx, &node{tree: n.tree, id: a.LocalNodeId, kind: a.Kind}, v), 0
}

func (n *node) Readdir(ctx context.Context) (gofs.DirStream, syscall.Errno) {
	n.tree.mu.Lock()
	defer n.tree.mu.Unlock()
	p, _, e := n.checked(ctx)
	if e != 0 {
		return nil, e
	}
	reader, err := repofs.New(ctx, n.tree.files, n.tree.frame, false)
	if err != nil {
		return nil, syscall.EIO
	}
	entries, err := reader.ReadEntries(p)
	if err != nil {
		return nil, gofs.ToErrno(err)
	}
	list := make([]fuse.DirEntry, 0, len(entries))
	for _, d := range entries {
		if _, e := childPath(p, d.Name); e != 0 {
			return nil, e
		}
		if d.Kind != d.Attr.Kind {
			return nil, syscall.EIO
		}
		v, e := n.tree.stable(d.Attr, &fuse.Attr{})
		if e != 0 {
			return nil, e
		}
		list = append(list, fuse.DirEntry{Name: d.Name, Mode: v.Mode, Ino: v.Ino})
	}
	return gofs.NewListDirStream(list), 0
}

func (n *node) Open(ctx context.Context, flags uint32) (gofs.FileHandle, uint32, syscall.Errno) {
	if flags&(syscall.O_ACCMODE|syscall.O_CREAT|syscall.O_TRUNC|syscall.O_APPEND) != 0 {
		return nil, 0, syscall.EROFS
	}
	n.tree.mu.Lock()
	defer n.tree.mu.Unlock()
	p, _, e := n.checked(ctx)
	if e != 0 {
		return nil, 0, e
	}
	r, e := n.tree.call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Open{Open: &pb.FsOpenOp{RelPath: p, Flags: pb.OpenFlags_OPEN_RDONLY}}})
	if e != 0 {
		return nil, 0, e
	}
	if r.HandleId == 0 {
		return nil, 0, syscall.EIO
	}
	h := &handle{s: n.tree.stream, id: r.HandleId, nodeID: n.id, read: true}
	if fillAttr(r.Attr, n.id, pb.NodeKind_NODE_KIND_FILE, &fuse.Attr{}) != 0 {
		h.Release(ctx)
		return nil, 0, syscall.EIO
	}
	return h, 0, 0
}
