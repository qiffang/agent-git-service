package adapter

import (
	"syscall"
	"testing"

	"github.com/hanwen/go-fuse/v2/fuse"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

func TestHandleSetattr(t *testing.T) {
	ctx := t.Context()
	a := &pb.FileAttr{LocalNodeId: "file", Kind: pb.NodeKind_NODE_KIND_FILE}
	calls := ""
	h := testHandle(func(q *pb.FsRequest) *pb.FsResponse {
		if op := q.GetTruncate(); op != nil {
			if op.HandleId != 7 || op.RelPath != "" || op.Size != 5 {
				t.Fatal(q)
			}
			a.Size = op.Size
			calls += "t"
		} else if op := q.GetChmod(); op != nil {
			if op.HandleId != 7 || op.RelPath != "" || op.Mode != 0644 {
				t.Fatal(q)
			}
			a.Mode = op.Mode
			calls += "c"
		} else {
			t.Fatal(q)
		}
		return &pb.FsResponse{Attr: a}
	})
	h.nodeID = a.LocalNodeId
	n := &node{tree: &tree{stream: h.s, writable: true}, kind: a.Kind, id: h.nodeID}
	var in fuse.SetAttrIn
	var out fuse.AttrOut
	in.Valid = fuse.FATTR_SIZE | fuse.FATTR_MODE | fuse.FATTR_FH
	in.Size = 5
	in.Mode = 04644
	if e := n.Setattr(ctx, h, &in, &out); e != 0 || out.Size != 5 || out.Mode != syscall.S_IFREG|0644 || out.Nlink != 0 {
		t.Fatal(e, out)
	}
	if e := n.Setattr(ctx, nil, &in, &out); e != syscall.EBADF {
		t.Fatal(e)
	}
	h.write = false
	if e := n.Setattr(ctx, h, &in, &out); e != syscall.EBADF {
		t.Fatal(e)
	}
	in.Valid = fuse.FATTR_MTIME
	if e := n.Setattr(ctx, h, &in, &out); e != syscall.ENOTSUP {
		t.Fatal(e)
	}
	in.Valid = fuse.FATTR_MODE
	h.id = 0
	if e := n.Setattr(ctx, h, &in, &out); e != syscall.EBADF {
		t.Fatal(e)
	}
	n.tree.writable = false
	if e := n.Setattr(ctx, h, &in, &out); e != syscall.EROFS {
		t.Fatal(e)
	}
	if calls != "tc" {
		t.Fatal(calls)
	}
}

func TestDirectoryOperations(t *testing.T) {
	ctx := t.Context()
	a := &pb.FileAttr{LocalNodeId: "dir", Kind: pb.NodeKind_NODE_KIND_DIR}
	files := channel(func(q *pb.FsRequest) *pb.FsResponse {
		switch {
		case q.GetStat() != nil:
		case q.GetReadDir() != nil:
			return &pb.FsResponse{}
		case q.GetFsync() != nil:
			if q.GetFsync().RelPath != "" || q.GetFsync().HandleId != 0 {
				t.Fatal(q)
			}
			return &pb.FsResponse{Errno: 5}
		case q.GetUtimes() != nil:
			if q.GetUtimes().MtimeMs != 1234 {
				t.Fatal(q)
			}
			a.MtimeMs = 1234
		default:
			t.Fatal(q)
		}
		return &pb.FsResponse{Attr: a}
	})
	r, err := NewRoot(ctx, files, 4096, 64, true)
	if err != nil {
		t.Fatal(err)
	}
	n := r.(*node)
	fh, _, e := n.OpendirHandle(ctx, 0)
	if e != 0 {
		t.Fatal(e)
	}
	d := fh.(*directory)
	defer d.Releasedir(ctx, 0)
	if item, e := d.Readdirent(ctx); item != nil || e != 0 {
		t.Fatal(item, e)
	}
	if d.Seekdir(ctx, 0) != 0 || d.Fsyncdir(ctx, 0) != syscall.EIO {
		t.Fatal("dir sync")
	}
	if e = n.Getattr(ctx, d, &fuse.AttrOut{}); e != 0 {
		t.Fatal(e)
	}
	var in fuse.SetAttrIn
	in.Valid = fuse.FATTR_MTIME
	in.Mtime = 1
	in.Mtimensec = 234000000
	if e = n.Setattr(ctx, nil, &in, &fuse.AttrOut{}); e != 0 || a.MtimeMs != 1234 {
		t.Fatal(e)
	}
}
