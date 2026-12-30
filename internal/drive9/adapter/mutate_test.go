package adapter

import (
	"syscall"
	"testing"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

func TestMutationCallbacks(t *testing.T) {
	ctx := t.Context()
	root := &pb.FileAttr{LocalNodeId: "root", Kind: pb.NodeKind_NODE_KIND_DIR}
	file := &pb.FileAttr{LocalNodeId: "obj", Kind: pb.NodeKind_NODE_KIND_FILE}
	calls := ""
	files := channel(func(q *pb.FsRequest) *pb.FsResponse {
		switch {
		case q.GetStat() != nil:
			if q.GetStat().RelPath == "tmp" {
				return &pb.FsResponse{Attr: file}
			}
			if q.GetStat().RelPath != "" {
				t.Fatal(q)
			}
			return &pb.FsResponse{Attr: root}
		case q.GetOpen() != nil:
			o := q.GetOpen()
			if !o.Create || !o.Exclusive || o.Flags != pb.OpenFlags_OPEN_RDWR || o.Mode != 0600 || o.RelPath != "tmp" {
				t.Fatal(q)
			}
			calls += "o"
			return &pb.FsResponse{Attr: file, HandleId: 8}
		case q.GetWriteAt() != nil:
			w := q.GetWriteAt()
			if w.HandleId != 8 || !w.Append || w.Offset != 0 {
				t.Fatal(q)
			}
			calls += "w"
			return &pb.FsResponse{BytesWritten: int64(len(w.Data))}
		case q.GetClose() != nil:
			calls += "c"
		case q.GetLink() != nil:
			if q.GetLink().OldRelPath != "tmp" || q.GetLink().NewRelPath != "hard" {
				t.Fatal(q)
			}
			calls += "l"
			return &pb.FsResponse{Attr: file}
		case q.GetRename() != nil:
			if !q.GetRename().NoReplace || q.GetRename().OldRelPath != "hard" || q.GetRename().NewRelPath != "dest" {
				t.Fatal(q)
			}
			calls += "r"
		case q.GetRemove() != nil:
			if q.GetRemove().Directory {
				calls += "d"
			} else {
				calls += "u"
			}
		case q.GetMkdir() != nil:
			calls += "m"
			return &pb.FsResponse{Attr: &pb.FileAttr{Kind: root.Kind, LocalNodeId: "dir"}}
		default:
			t.Fatal(q)
		}
		return &pb.FsResponse{}
	})
	r, err := NewRoot(ctx, files, 4096, 100, true)
	if err != nil {
		t.Fatal(err)
	}
	n := r.(*node)
	raw := fs.NewNodeFS(n, &fs.Options{})
	var created fuse.CreateOut
	if s := raw.Create(nil, &fuse.CreateIn{InHeader: fuse.InHeader{NodeId: 1}, Flags: syscall.O_RDWR | syscall.O_EXCL | syscall.O_APPEND, Mode: 0600}, "tmp", &created); s != 0 {
		t.Fatal(s)
	}
	header := fuse.InHeader{NodeId: created.NodeId}
	if count, s := raw.Write(nil, &fuse.WriteIn{InHeader: header, Fh: created.Fh, Offset: 9, Size: 1}, []byte("x")); s != 0 || count != 1 {
		t.Fatal(s, count)
	}
	raw.Release(nil, &fuse.ReleaseIn{InHeader: header, Fh: created.Fh})
	src := n.GetChild("tmp").Operations()
	linked, e := n.Link(ctx, src, "hard", &fuse.EntryOut{})
	if e != 0 || linked.StableAttr().Ino != created.Ino {
		t.Fatal(e)
	}
	if n.Rename(ctx, "hard", n, "dest", 1) != 0 || n.Unlink(ctx, "dest") != 0 {
		t.Fatal(calls)
	}
	if _, e = n.Mkdir(ctx, "dir", 0755, &fuse.EntryOut{}); e != 0 || n.Rmdir(ctx, "dir") != 0 {
		t.Fatal(calls)
	}
	if calls != "owclrumd" {
		t.Fatal(calls)
	}
	other, err := NewRoot(ctx, files, 4096, 100, false)
	if err != nil {
		t.Fatal(err)
	}
	if n.Rename(ctx, "tmp", other, "new", 0) != syscall.EXDEV || n.Rename(ctx, "tmp", n, "new", 2) != syscall.ENOTSUP {
		t.Fatal("rename")
	}
	if _, e = n.Link(ctx, other, "a", &fuse.EntryOut{}); e != syscall.EXDEV {
		t.Fatal(e)
	}
	for _, flags := range []uint32{syscall.O_WRONLY, syscall.O_RDWR, syscall.O_CREAT, syscall.O_TRUNC, syscall.O_APPEND} {
		if _, _, e := other.(*node).Open(ctx, flags); e != syscall.EROFS {
			t.Fatal(flags, e)
		}
	}
	if other.(*node).Unlink(ctx, "tmp") != syscall.EROFS {
		t.Fatal("read-only")
	}
	if _, _, e = other.(*node).tree.open(ctx, "tmp", "obj", syscall.O_WRONLY, 0, false); e != syscall.EROFS {
		t.Fatal(e)
	}
	for _, flags := range []uint32{syscall.O_ACCMODE, syscall.O_EXCL, syscall.O_CREAT, syscall.O_TRUNC} {
		if _, _, e = n.tree.open(ctx, "tmp", "obj", flags, 0, false); e != syscall.EINVAL {
			t.Fatal(flags, e)
		}
	}
	if calls != "owclrumd" {
		t.Fatal(calls)
	}
}
