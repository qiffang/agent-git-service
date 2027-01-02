package repofs

import (
	"context"
	"errors"
	"github.com/go-git/go-billy/v5"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"io"
	"os"
	"strings"
	"syscall"
	"testing"
)

type call func(*pb.FsRequest) *pb.FsResponse

func (c call) Call(ctx context.Context, r *pb.FsRequest) (*pb.FsResponse, error) { return c(r), nil }
func TestIO(t *testing.T) {
	buf := ""
	closed := false
	c := call(func(r *pb.FsRequest) *pb.FsResponse {
		out := &pb.FsResponse{}
		switch {
		case r.GetOpen() != nil:
			out.HandleId = 9
		case r.GetReadAt() != nil:
			op := r.GetReadAt()
			if op.HandleId != 9 || op.Length > 3 {
				t.Fatal(op)
			}
			end := min(len(buf), int(op.Offset)+int(op.Length))
			out.Data = []byte(buf[op.Offset:end])
			out.Eof = end == len(buf)
		case r.GetWriteAt() != nil:
			op := r.GetWriteAt()
			if op.HandleId != 9 || len(op.Data) > 3 || int(op.Offset) != len(buf) {
				t.Fatal(op)
			}
			buf += string(op.Data)
			out.BytesWritten = int64(len(op.Data))
		case r.GetStat() != nil:
			out.Attr = &pb.FileAttr{Size: int64(len(buf))}
		case r.GetFlush() != nil:
			out.Errno = 28
		case r.GetFsync() != nil:
		case r.GetClose() != nil:
			closed = true
		default:
			t.Fatalf("unexpected request %v", r)
		}
		return out
	})
	f, e := New(t.Context(), c, 3, true)
	if e != nil {
		t.Fatal(e)
	}
	h, e := f.Create("objects/tmp")
	if e != nil {
		t.Fatal(e)
	}
	if n, e := h.Write([]byte("abcdefg")); n != 7 || e != nil {
		t.Fatal(n, e)
	}
	if off, e := h.Seek(-4, io.SeekEnd); off != 3 || e != nil {
		t.Fatal(off, e)
	}
	if got, e := io.ReadAll(h); string(got) != "defg" || e != nil {
		t.Fatal(string(got), e)
	}
	if e := h.Close(); !closed || !errors.Is(e, syscall.ENOSPC) {
		t.Fatal(e)
	}
	if _, e = h.Read(nil); e != os.ErrClosed {
		t.Fatal(e)
	}
}
func TestBoundary(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f, _ := New(ctx, call(func(r *pb.FsRequest) *pb.FsResponse { t.Fatalf("unexpected call %v", r); return nil }), 1024, false)
	for _, p := range []string{"../other", "/other", "objects/../config", "a\\b", "a\x00b"} {
		if _, e := f.Open(p); e != billy.ErrCrossedBoundary {
			t.Fatal(p, e)
		}
	}
	if _, e := f.Create("x"); e != billy.ErrReadOnly {
		t.Fatal(e)
	}
	if e := f.Rename("x", "y"); e != billy.ErrReadOnly {
		t.Fatal(e)
	}
	cancel()
	if _, e := f.Stat("HEAD"); e != context.Canceled {
		t.Fatal(e)
	}
}
func TestDirectory(t *testing.T) {
	for _, invalid := range []bool{false, true} {
		f, _ := New(t.Context(), call(func(r *pb.FsRequest) *pb.FsResponse {
			op := r.GetReadDir()
			if op == nil || op.RelPath != "objects/pack" || !op.IncludeAttrs {
				t.Fatal(r)
			}
			name, next := "z", "next"
			if op.Cursor != "" {
				name, next = "a", ""
				if invalid {
					name = "../bad"
				}
			}
			return &pb.FsResponse{Entries: []*pb.DirEntry{{Name: name, Attr: &pb.FileAttr{}}}, NextCursor: next}
		}), 256, false)
		sub, _ := f.Chroot("objects")
		list, e := sub.ReadDir("pack")
		if invalid {
			if e == nil || list != nil {
				t.Fatal("unsafe name")
			}
			continue
		}
		if e != nil || len(list) != 2 || list[0].Name() != "a" {
			t.Fatal(e, list)
		}
	}
}
func TestShortWrite(t *testing.T) {
	f, _ := New(t.Context(), call(func(r *pb.FsRequest) *pb.FsResponse { return &pb.FsResponse{HandleId: 1, BytesWritten: 1} }), 16, true)
	h, _ := f.Create("tmp")
	if n, e := io.Copy(h, strings.NewReader("more")); e != io.ErrShortWrite || n != 1 {
		t.Fatal(n, e)
	}
	if !errors.Is(h.Close(), io.ErrShortWrite) {
		t.Fatal("lost write error")
	}
}
