package repofs

import (
	"errors"
	"github.com/go-git/go-billy/v5"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"io"
	"math"
	"os"
	"strings"
	"syscall"
	"testing"
)

func TestOpenEdges(t *testing.T) {
	for _, errno := range []int32{1, 13} {
		f, _ := New(t.Context(), call(func(*pb.FsRequest) *pb.FsResponse { return &pb.FsResponse{Errno: errno} }), 16, true)
		if _, err := f.Stat("config"); !errors.Is(err, os.ErrPermission) {
			t.Fatal(err)
		}
	}
	calls := 0
	f, _ := New(t.Context(), call(func(*pb.FsRequest) *pb.FsResponse { calls++; return &pb.FsResponse{HandleId: 7} }), 16, true)
	for _, flag := range []int{os.O_TRUNC, os.O_EXCL, os.O_RDWR | os.O_WRONLY} {
		if _, e := f.OpenFile("x", flag, 0); e != os.ErrInvalid {
			t.Fatal(flag, e)
		}
	}
	if calls != 0 {
		t.Fatal("invalid open forwarded")
	}
	h, e := f.OpenFile("x", os.O_CREATE|os.O_RDONLY, 0600)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = h.Write([]byte("x")); e != os.ErrPermission {
		t.Fatal(e)
	}
	if e = h.Truncate(1); e != os.ErrPermission {
		t.Fatal(e)
	}
	if h.Lock() != billy.ErrNotSupported || h.Unlock() != billy.ErrNotSupported {
		t.Fatal("unexpected lock")
	}
	if h.Close() != nil || calls != 2 {
		t.Fatal("readonly close")
	}
}
func TestTempRoots(t *testing.T) {
	for _, root := range []string{"", "objects"} {
		for _, dir := range []string{"", ".", "/"} {
			calls := 0
			f, _ := New(t.Context(), call(func(r *pb.FsRequest) *pb.FsResponse {
				op := r.GetOpen()
				if op == nil || !op.Exclusive || !op.Create || !strings.HasPrefix(op.RelPath, strings.TrimPrefix(root+"/tmp", "/")) {
					t.Fatal(r)
				}
				calls++
				if calls == 1 {
					return &pb.FsResponse{Errno: 17}
				}
				return &pb.FsResponse{HandleId: 1}
			}), 16, true)
			sub, _ := f.Chroot(root)
			if _, e := sub.TempFile(dir, "../"); e == nil {
				t.Fatal("bad prefix")
			}
			if _, e := sub.TempFile(dir, "tmp"); e != nil || calls != 2 {
				t.Fatal(e)
			}
		}
	}
}
func TestAppend(t *testing.T) {
	offset := int64(7)
	f, _ := New(t.Context(), call(func(r *pb.FsRequest) *pb.FsResponse {
		out := &pb.FsResponse{HandleId: 1}
		if w := r.GetWriteAt(); w != nil {
			if !w.Append || w.Offset != 0 {
				t.Fatal(w)
			}
			out.BytesWritten = int64(len(w.Data))
			out.PinnedOffset = offset
			if offset < math.MaxInt64 {
				offset += out.BytesWritten
			}
		}
		if r.GetFsync() != nil {
			out.Errno = 28
		}
		if r.GetClose() != nil {
			out.Errno = 13
		}
		return out
	}), 2, true)
	h, _ := f.OpenFile("x", os.O_RDWR|os.O_APPEND, 0)
	if h.Truncate(-1) != os.ErrInvalid || h.Truncate(5) != nil {
		t.Fatal("truncate")
	}
	h.Seek(math.MaxInt64, io.SeekStart)
	if n, e := h.Write([]byte("abcd")); n != 4 || e != nil {
		t.Fatal(n, e)
	}
	if off, e := h.Seek(0, io.SeekCurrent); off != 11 || e != nil {
		t.Fatal(off, e)
	}
	offset = math.MaxInt64
	if _, e := h.Write([]byte("a")); e != syscall.EIO || h.Truncate(1) != e {
		t.Fatal(e)
	}
	if e := h.Close(); !errors.Is(e, syscall.EIO) || !errors.Is(e, os.ErrPermission) || !errors.Is(e, syscall.ENOSPC) {
		t.Fatal(e)
	}
}
func TestDirectoryMutations(t *testing.T) {
	f, _ := New(t.Context(), call(func(r *pb.FsRequest) *pb.FsResponse {
		out := &pb.FsResponse{}
		switch {
		case r.GetMkdir() != nil:
			out.Errno = 17
		case r.GetStat() != nil:
			out.Attr = &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_DIR}
			if r.GetStat().RelPath == "file" {
				out.Attr.Kind = pb.NodeKind_NODE_KIND_FILE
			}
		case r.GetRemove() != nil:
			if r.GetRemove().Directory != (r.GetRemove().RelPath == "dir") {
				t.Fatal(r)
			}
		case r.GetRename() != nil:
			if r.GetRename().NoReplace != strings.HasPrefix(r.GetRename().NewRelPath, "objects/") {
				t.Fatal(r)
			}
		case r.GetReadLink() != nil:
			out.LinkTarget = "file"
		default:
			t.Fatal(r)
		}
		return out
	}), 16, true)
	if f.MkdirAll("dir", 0755) != nil || f.MkdirAll("file", 0755) != syscall.ENOTDIR {
		t.Fatal("mkdir")
	}
	if f.Remove("dir") != nil || f.Remove("file") != nil || f.Remove("/") != os.ErrPermission {
		t.Fatal("remove")
	}
	if f.Rename("tmp", "objects/aa/x") != nil || f.Rename("tmp", "x") != nil || f.Rename("/", "x") != os.ErrPermission {
		t.Fatal("rename")
	}
	if s, e := f.Readlink("link"); s != "file" || e != nil || f.Symlink("x", "y") != billy.ErrNotSupported {
		t.Fatal(s, e)
	}
}
func TestBadReplies(t *testing.T) {
	entry := &pb.DirEntry{Name: "x", Attr: &pb.FileAttr{}}
	for _, reply := range []*pb.FsResponse{
		{NextCursor: "next"}, {Entries: []*pb.DirEntry{entry, entry}}, {Entries: make([]*pb.DirEntry, 129)}, {Entries: []*pb.DirEntry{entry}, NextCursor: "same"}, {Entries: []*pb.DirEntry{{Name: "x", Attr: &pb.FileAttr{Size: -1}}}},
	} {
		f, _ := New(t.Context(), call(func(*pb.FsRequest) *pb.FsResponse { return reply }), 1, true)
		if _, e := f.ReadDir("."); e == nil {
			t.Fatal("bad page")
		}
	}
	for _, data := range []string{"", "too long", "x"} {
		f, _ := New(t.Context(), call(func(*pb.FsRequest) *pb.FsResponse {
			return &pb.FsResponse{HandleId: 1, Data: []byte(data), Attr: &pb.FileAttr{Size: -1}}
		}), 3, true)
		if _, e := f.Stat("x"); e == nil {
			t.Fatal("negative size")
		}
		h, _ := f.Open("x")
		buf := make([]byte, 3)
		n, e := h.ReadAt(buf, 4)
		if data == "x" {
			if n != 3 || e != nil || string(buf) != "xxx" {
				t.Fatal(n, e)
			}
		} else if e != syscall.EIO {
			t.Fatal(e)
		}
		if o, _ := h.Seek(0, io.SeekCurrent); o != 0 {
			t.Fatal(o)
		}
	}
}
