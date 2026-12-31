// Package repofs adapts a single pre-bound Drive9 repository to go-git.
// The transport owns correlation, sequence allocation and authorization.
package repofs

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/go-git/go-billy/v5"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

type Channel interface {
	Call(context.Context, *pb.FsRequest) (*pb.FsResponse, error)
}
type FS struct {
	ctx      context.Context
	client   Channel
	root     string
	frame    int
	writable bool
}

var _ billy.Filesystem = (*FS)(nil)

func New(ctx context.Context, c Channel, frame int, writable bool) (*FS, error) {
	if ctx == nil || c == nil || frame < 1 || frame > 256<<10 {
		return nil, fs.ErrInvalid
	}
	return &FS{ctx: ctx, client: c, frame: frame, writable: writable}, nil
}
func (f *FS) call(req *pb.FsRequest) (*pb.FsResponse, error) {
	if err := f.ctx.Err(); err != nil {
		return nil, err
	}
	res, err := f.client.Call(f.ctx, req)
	if err != nil {
		return nil, err
	}
	if res == nil {
		return nil, syscall.EIO
	}
	if res.Errno != 0 || res.ErrorCode != "" {
		switch res.Errno {
		case 2:
			return nil, os.ErrNotExist
		case 17:
			return nil, os.ErrExist
		case 1, 13:
			return nil, os.ErrPermission
		case 20:
			return nil, syscall.ENOTDIR
		case 21:
			return nil, syscall.EISDIR
		case 22:
			return nil, os.ErrInvalid
		case 28:
			return nil, syscall.ENOSPC
		case 30:
			return nil, syscall.EROFS
		case 39:
			return nil, syscall.ENOTEMPTY
		case 116:
			return nil, syscall.ESTALE
		}
		return nil, syscall.EIO
	}
	if err = f.ctx.Err(); err != nil {
		return nil, err
	}
	return res, nil
}
func (f *FS) resolve(name string) (string, error) {
	if name == "" || name == "." || name == "/" {
		return f.root, nil
	}
	if !fs.ValidPath(name) || strings.ContainsAny(name, "\\\x00") {
		return "", billy.ErrCrossedBoundary
	}
	return path.Join(f.root, name), nil
}
func (f *FS) Root() string                { return "/" + f.root }
func (f *FS) Join(parts ...string) string { return path.Join(parts...) }
func (f *FS) Chroot(name string) (billy.Filesystem, error) {
	p, err := f.resolve(name)
	if err != nil {
		return nil, err
	}
	sub := *f
	sub.root = p
	return &sub, nil
}
func (f *FS) Open(name string) (billy.File, error) { return f.OpenFile(name, os.O_RDONLY, 0) }
func (f *FS) Create(name string) (billy.File, error) {
	return f.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0666)
}
func (f *FS) OpenFile(name string, flags int, mode os.FileMode) (billy.File, error) {
	p, err := f.resolve(name)
	if err != nil {
		return nil, err
	}
	if flags & ^(os.O_WRONLY|os.O_RDWR|os.O_APPEND|os.O_CREATE|os.O_TRUNC|os.O_EXCL) != 0 {
		return nil, fs.ErrInvalid
	}
	op := &pb.FsOpenOp{RelPath: p, Create: flags&os.O_CREATE != 0, Trunc: flags&os.O_TRUNC != 0, Exclusive: flags&os.O_EXCL != 0, Mode: uint32(mode.Perm())}
	switch flags & (os.O_WRONLY | os.O_RDWR) {
	case os.O_RDONLY:
		op.Flags = pb.OpenFlags_OPEN_RDONLY
	case os.O_WRONLY:
		op.Flags = pb.OpenFlags_OPEN_WRONLY
	case os.O_RDWR:
		op.Flags = pb.OpenFlags_OPEN_RDWR
	default:
		return nil, fs.ErrInvalid
	}
	write := op.Flags != pb.OpenFlags_OPEN_RDONLY
	if !write && op.Trunc || op.Exclusive && !op.Create {
		return nil, fs.ErrInvalid
	}
	if !f.writable && (write || op.Create || op.Trunc) {
		return nil, billy.ErrReadOnly
	}
	r, err := f.call(&pb.FsRequest{Op: &pb.FsRequest_Open{Open: op}})
	if err != nil {
		return nil, err
	}
	if r.HandleId == 0 {
		return nil, syscall.EIO
	}
	return &file{fs: f, name: name, id: r.HandleId, write: write, read: op.Flags != pb.OpenFlags_OPEN_WRONLY, appendMode: flags&os.O_APPEND != 0}, nil
}
func (f *FS) TempFile(dir, prefix string) (billy.File, error) {
	if _, err := f.resolve(dir); err != nil || strings.ContainsAny(prefix, "/\\\x00") {
		return nil, fs.ErrInvalid
	}
	if dir == "/" {
		dir = ""
	}
	for range 10 {
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return nil, err
		}
		h, e := f.OpenFile(path.Join(dir, fmt.Sprintf("%s%x", prefix, nonce)), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if !errors.Is(e, os.ErrExist) {
			return h, e
		}
	}
	return nil, os.ErrExist
}

type info struct {
	name string
	attr *pb.FileAttr
}

func (i info) Name() string { return i.name }
func (i info) Size() int64  { return i.attr.Size }
func (i info) IsDir() bool  { return i.attr.Kind == pb.NodeKind_NODE_KIND_DIR }
func (i info) Mode() os.FileMode {
	m := os.FileMode(i.attr.Mode).Perm()
	if i.IsDir() {
		return m | os.ModeDir
	}
	if i.attr.Kind == pb.NodeKind_NODE_KIND_SYMLINK {
		return m | os.ModeSymlink
	}
	return m
}
func (i info) ModTime() time.Time { return time.UnixMilli(i.attr.MtimeMs) }
func (i info) Sys() any           { return nil }
func (f *FS) stat(name string, follow bool) (os.FileInfo, error) {
	p, e := f.resolve(name)
	if e != nil {
		return nil, e
	}
	r, e := f.call(&pb.FsRequest{Op: &pb.FsRequest_Stat{Stat: &pb.FsStatOp{RelPath: p, FollowSymlinks: follow}}})
	if e != nil {
		return nil, e
	}
	if r.Attr == nil || r.Attr.Size < 0 {
		return nil, syscall.EIO
	}
	return info{path.Base(p), r.Attr}, nil
}
func (f *FS) Stat(name string) (os.FileInfo, error)  { return f.stat(name, true) }
func (f *FS) Lstat(name string) (os.FileInfo, error) { return f.stat(name, false) }
func (f *FS) ReadDir(name string) ([]os.FileInfo, error) {
	entries, e := f.ReadEntries(name)
	if e != nil {
		return nil, e
	}
	var out []os.FileInfo
	for _, d := range entries {
		out = append(out, info{d.Name, d.Attr})
	}
	return out, nil
}

// ReadEntries retains stream-local identities for the FUSE adapter.
func (f *FS) ReadEntries(name string) ([]*pb.DirEntry, error) {
	var out []*pb.DirEntry
	err := f.visit(name, func(d *pb.DirEntry) error { out = append(out, d); return nil })
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// VisitDir stops before requesting the next page if the consumer returns an error.
func (f *FS) VisitDir(name string, visit func(os.FileInfo) error) error {
	return f.visit(name, func(d *pb.DirEntry) error { return visit(info{d.Name, d.Attr}) })
}

func (f *FS) visit(name string, visit func(*pb.DirEntry) error) error {
	p, e := f.resolve(name)
	if e != nil {
		return e
	}
	op := &pb.FsReadDirOp{RelPath: p, Limit: 128, IncludeAttrs: true}
	seen := map[string]bool{}
	for {
		r, e := f.call(&pb.FsRequest{Op: &pb.FsRequest_ReadDir{ReadDir: op}})
		if e != nil {
			return e
		}
		if len(seen)+len(r.Entries) > 65536 || len(r.NextCursor) > 4096 {
			return syscall.EOVERFLOW
		}
		if len(r.Entries) > 128 {
			return syscall.EIO
		}
		for _, d := range r.Entries {
			if d == nil || d.Attr == nil || d.Attr.Size < 0 || len(d.Name) > 255 || !fs.ValidPath(d.Name) || d.Name == "." || strings.ContainsAny(d.Name, "/\\\x00") || seen[d.Name] {
				return syscall.EIO
			}
			seen[d.Name] = true
			if err := visit(d); err != nil {
				return err
			}
		}
		if r.NextCursor == "" {
			break
		}
		if r.NextCursor == op.Cursor || len(r.Entries) == 0 {
			return syscall.EIO
		}
		op.Cursor = r.NextCursor
	}
	return nil
}
func (f *FS) MkdirAll(name string, mode os.FileMode) error {
	if !f.writable {
		return billy.ErrReadOnly
	}
	p, e := f.resolve(name)
	if e != nil {
		return e
	}
	if p == f.root {
		return nil
	}
	cur := ""
	for _, part := range strings.Split(name, "/") {
		cur = path.Join(cur, part)
		_, err := f.call(&pb.FsRequest{Op: &pb.FsRequest_Mkdir{Mkdir: &pb.FsMkdirOp{RelPath: path.Join(f.root, cur), Mode: uint32(mode.Perm())}}})
		if errors.Is(err, os.ErrExist) {
			i, e := f.Lstat(cur)
			if e != nil {
				return e
			}
			if !i.IsDir() {
				return syscall.ENOTDIR
			}
		} else if err != nil {
			return err
		}
	}
	return nil
}
func (f *FS) Remove(name string) error {
	if !f.writable {
		return billy.ErrReadOnly
	}
	p, e := f.resolve(name)
	if e != nil {
		return e
	}
	if p == f.root {
		return os.ErrPermission
	}
	i, e := f.Lstat(name)
	if e != nil {
		return e
	}
	_, e = f.call(&pb.FsRequest{Op: &pb.FsRequest_Remove{Remove: &pb.FsRemoveOp{RelPath: p, Directory: i.IsDir()}}})
	return e
}
func (f *FS) Rename(src, dst string) error {
	if !f.writable {
		return billy.ErrReadOnly
	}
	a, e := f.resolve(src)
	if e != nil {
		return e
	}
	b, e := f.resolve(dst)
	if e != nil {
		return e
	}
	if a == f.root || b == f.root {
		return os.ErrPermission
	}
	if strings.HasPrefix(b, "objects/") {
		if err := f.MkdirAll(path.Dir(dst), 0755); err != nil {
			return err
		}
	}
	_, e = f.call(&pb.FsRequest{Op: &pb.FsRequest_Rename{Rename: &pb.FsRenameOp{OldRelPath: a, NewRelPath: b, NoReplace: strings.HasPrefix(b, "objects/")}}})
	return e
}
func (f *FS) Symlink(target, link string) error { return billy.ErrNotSupported }
func (f *FS) Readlink(name string) (string, error) {
	p, e := f.resolve(name)
	if e != nil {
		return "", e
	}
	r, e := f.call(&pb.FsRequest{Op: &pb.FsRequest_ReadLink{ReadLink: &pb.FsReadLinkOp{RelPath: p}}})
	if e != nil {
		return "", e
	}
	return r.LinkTarget, nil
}

func (f *FS) Capabilities() billy.Capability {
	c := billy.ReadCapability | billy.SeekCapability
	if f.writable {
		c |= billy.WriteCapability | billy.ReadAndWriteCapability | billy.TruncateCapability
	}
	return c
}
