package adapter

import (
	"syscall"
	"testing"

	"github.com/hanwen/go-fuse/v2/fuse"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

func TestGetattrOpenHandle(t *testing.T) {
	a := &pb.FileAttr{LocalNodeId: "original", Kind: pb.NodeKind_NODE_KIND_FILE, Mode: 04755, Size: 31, MtimeMs: 1234, CtimeMs: 2345}
	calls := 0
	h := testHandle(func(q *pb.FsRequest) *pb.FsResponse {
		calls++
		op := q.GetStat()
		if op.GetHandleId() != 7 || op.RelPath != "" || op.FollowSymlinks {
			t.Fatal(q)
		}
		return &pb.FsResponse{Attr: a}
	})
	h.nodeID = "original"
	for _, links := range []uint32{2, 1, 0} {
		a.Nlink = links
		var out fuse.AttrOut
		if e := h.Getattr(t.Context(), &out); e != 0 || out.Nlink != links || out.Size != 31 || out.Mode != syscall.S_IFREG|0755 || out.Mtime != 1 || out.Mtimensec != 234000000 || out.Ctime != 2 || out.Ctimensec != 345000000 {
			t.Fatal(e, out)
		}
	}
	a.LocalNodeId = "replacement"
	var out fuse.AttrOut
	if e := h.Getattr(t.Context(), &out); e != syscall.EIO || out.Size != 0 {
		t.Fatal(e, out)
	}
	h.id = 0
	if e := h.Getattr(t.Context(), &out); e != syscall.EBADF || calls != 4 {
		t.Fatal(e, calls)
	}
}

func TestInvalidAttr(t *testing.T) {
	const file = pb.NodeKind_NODE_KIND_FILE
	for _, a := range []*pb.FileAttr{nil, {Kind: file}, {LocalNodeId: "a", Kind: file, Size: -1}, {LocalNodeId: "a", Kind: pb.NodeKind_NODE_KIND_DIR}} {
		var out fuse.Attr
		if e := fillAttr(a, "a", file, &out); e != syscall.EIO {
			t.Fatal(a, e)
		}
	}
}
