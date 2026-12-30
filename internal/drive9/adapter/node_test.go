package adapter

import (
	"strings"
	"syscall"
	"testing"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

func TestBridgeIdentity(t *testing.T) {
	root := &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_DIR, LocalNodeId: "root"}
	a := &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_FILE, LocalNodeId: "one", Nlink: 2}
	closed, removed, replace := 0, false, false
	files := channel(func(q *pb.FsRequest) *pb.FsResponse {
		switch {
		case q.GetStat() != nil:
			s := q.GetStat()
			if s.HandleId != 0 {
				if s.HandleId != 7 || s.RelPath != "" {
					t.Fatal(s)
				}
				return &pb.FsResponse{Attr: a}
			}
			if s.RelPath == "" {
				return &pb.FsResponse{Attr: root}
			}
			if removed {
				t.Fatal("used old path")
			}
			if s.RelPath != "a" && s.RelPath != "b" {
				t.Fatal(s)
			}
			return &pb.FsResponse{Attr: a}
		case q.GetOpen() != nil:
			if q.GetOpen().Flags != pb.OpenFlags_OPEN_RDONLY {
				t.Fatal(q)
			}
			if replace {
				return &pb.FsResponse{HandleId: 7, Attr: &pb.FileAttr{Kind: a.Kind, LocalNodeId: "other"}}
			}
			return &pb.FsResponse{HandleId: 7, Attr: a}
		case q.GetClose() != nil:
			if q.GetClose().HandleId != 7 {
				t.Fatal(q)
			}
			closed++
			return &pb.FsResponse{}
		case q.GetReadDir() != nil:
			d := q.GetReadDir()
			if !d.IncludeAttrs || d.Limit != 128 || d.RelPath != "" {
				t.Fatal(d)
			}
			name, next := "b", "next"
			if d.Cursor == "next" {
				name, next = "a", ""
			}
			return &pb.FsResponse{Entries: []*pb.DirEntry{{Name: name, Kind: a.Kind, Attr: a}}, NextCursor: next}
		}
		t.Fatalf("unexpected %v", q)
		return nil
	})
	n, err := NewRoot(t.Context(), files, 1024, 7, false)
	if err != nil {
		t.Fatal(err)
	}
	raw := fs.NewNodeFS(n, &fs.Options{NullPermissions: true})
	dir, e := n.(*node).Readdir(t.Context())
	if e != 0 {
		t.Fatal(e)
	}
	defer dir.Close()
	var id, ino uint64
	for _, name := range []string{"a", "b"} {
		d, e := dir.Next()
		if e != 0 || d.Name != name || d.Ino <= 1 {
			t.Fatal(d, e)
		}
		var entry fuse.EntryOut
		if s := raw.Lookup(nil, &fuse.InHeader{NodeId: 1}, name, &entry); s != fuse.OK {
			t.Fatal(s)
		}
		if entry.Ino != d.Ino || id != 0 && (id != entry.NodeId || ino != entry.Ino) {
			t.Fatal(entry)
		}
		id, ino = entry.NodeId, entry.Ino
	}
	if dir.HasNext() {
		t.Fatal("extra entry")
	}
	header := fuse.InHeader{NodeId: id}
	var opened fuse.OpenOut
	replace = true
	if s := raw.Open(nil, &fuse.OpenIn{InHeader: header}, &opened); s != fuse.EIO || closed != 1 {
		t.Fatal(s, closed)
	}
	replace = false
	if s := raw.Open(nil, &fuse.OpenIn{InHeader: header}, &opened); s != fuse.OK {
		t.Fatal(s)
	}
	removed = true
	a.Nlink = 0
	var attr fuse.AttrOut
	if s := raw.GetAttr(nil, &fuse.GetAttrIn{InHeader: header}, &attr); s != fuse.OK || attr.Nlink != 0 || attr.Ino != ino {
		t.Fatal(s, attr)
	}
	raw.Release(nil, &fuse.ReleaseIn{InHeader: header, Fh: opened.Fh})
	if closed != 2 {
		t.Fatal(closed)
	}
}

func TestNodeFailures(t *testing.T) {
	for _, name := range []string{"", "..", ".", "a/b", "/", "a\\b", "a\x00b", strings.Repeat("a", 256)} {
		if _, e := childPath("", name); e == 0 {
			t.Fatal(name)
		}
	}
	if _, e := childPath(strings.Repeat("a", 1023), "x"); e != syscall.ENAMETOOLONG {
		t.Fatal(e)
	}
	for _, frame := range []int{-1, 0, 1, 256 << 10, 256<<10 + 1} {
		files := channel(func(*pb.FsRequest) *pb.FsResponse {
			return &pb.FsResponse{Attr: &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_DIR, LocalNodeId: "root"}}
		})
		_, e := NewRoot(t.Context(), files, frame, 4, false)
		if (e == nil) != (frame == 1 || frame == 256<<10) {
			t.Fatal(frame, e)
		}
	}
	if _, e := NewRoot(t.Context(), nil, 1, 4, false); e == nil {
		t.Fatal("nil channel")
	}
	for _, a := range []*pb.FileAttr{nil, {}, {Kind: pb.NodeKind_NODE_KIND_FILE, LocalNodeId: "wrong"}} {
		if _, e := NewRoot(t.Context(), channel(func(*pb.FsRequest) *pb.FsResponse { return &pb.FsResponse{Attr: a} }), 1, 4, false); e == nil {
			t.Fatal(a)
		}
	}
}

func TestIdentityBudget(t *testing.T) {
	a := &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_DIR, LocalNodeId: "root"}
	files := channel(func(*pb.FsRequest) *pb.FsResponse { return &pb.FsResponse{Attr: a} })
	if _, e := NewRoot(t.Context(), files, 1024, 3, false); e != syscall.ENOMEM {
		t.Fatal(e)
	}
	root, err := NewRoot(t.Context(), files, 1024, 5, false)
	if err != nil {
		t.Fatal(err)
	}
	tree := root.(*node).tree
	for _, id := range []string{"a", "a", "b"} {
		_, e := tree.stable(&pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_FILE, LocalNodeId: id}, &fuse.Attr{})
		if id == "b" && e != syscall.ENOMEM || id == "a" && e != 0 {
			t.Fatal(id, e)
		}
	}
}
