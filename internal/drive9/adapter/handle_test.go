package adapter

import (
	"context"
	"math"
	"syscall"
	"testing"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

type channel func(*pb.FsRequest) *pb.FsResponse

func (c channel) Call(_ context.Context, q *pb.FsRequest) (*pb.FsResponse, error) { return c(q), nil }
func testHandle(c channel) *handle {
	return &handle{s: &stream{files: c, frame: 3}, id: 7, read: true, write: true}
}

func TestReadRanges(t *testing.T) {
	off := int64(5)
	h := testHandle(func(q *pb.FsRequest) *pb.FsResponse {
		r := q.GetReadAt()
		if r.GetHandleId() != 7 || r.Offset != off || r.Length != 3 {
			t.Fatal(q)
		}
		if off == 5 {
			off += 3
			return &pb.FsResponse{Data: []byte("abc")}
		}
		return &pb.FsResponse{Data: []byte("d"), Eof: true}
	})
	got, e := h.Read(t.Context(), make([]byte, 6), 5)
	if e != 0 {
		t.Fatal(e)
	}
	data, status := got.Bytes(nil)
	if status != 0 || string(data) != "abcd" {
		t.Fatal(data, status)
	}
	got.Done()
	for _, res := range []*pb.FsResponse{nil, {}, {Data: []byte("long")}, {Errno: -1}, {Errno: 134}, {ErrorCode: "failed"}} {
		h := testHandle(func(*pb.FsRequest) *pb.FsResponse { return res })
		if got, e := h.Read(t.Context(), make([]byte, 3), 0); got != nil || e != syscall.EIO {
			t.Fatal(got, e)
		}
	}
}

func TestWriteAndSync(t *testing.T) {
	for _, tc := range []string{"normal", "append", "short", "overflow", "flush", "fsync", "close"} {
		t.Run(tc, func(t *testing.T) {
			var calls string
			appendMode := tc == "append" || tc == "overflow"
			h := testHandle(func(q *pb.FsRequest) *pb.FsResponse {
				switch {
				case q.GetWriteAt() != nil:
					calls += "w"
					w := q.GetWriteAt()
					if w.HandleId != 7 || w.Append != appendMode || string(w.Data) != "abc" || appendMode && w.Offset != 0 || !appendMode && w.Offset != 42 {
						t.Fatal(q)
					}
					if tc == "short" {
						return &pb.FsResponse{BytesWritten: 2}
					}
					if tc == "overflow" {
						return &pb.FsResponse{BytesWritten: 3, PinnedOffset: math.MaxInt64}
					}
					return &pb.FsResponse{BytesWritten: 3, PinnedOffset: 5}
				case q.GetFlush().GetHandleId() == 7:
					calls += "f"
					if tc == "flush" {
						return &pb.FsResponse{Errno: 5}
					}
				case q.GetFsync().GetHandleId() == 7:
					calls += "s"
					if tc == "fsync" {
						return &pb.FsResponse{Errno: 5}
					}
				case q.GetClose().GetHandleId() == 7:
					calls += "c"
					if tc == "close" {
						return &pb.FsResponse{Errno: 5}
					}
				default:
					t.Fatal(q)
				}
				return &pb.FsResponse{}
			})
			h.appendMode = appendMode
			ctx := t.Context()
			n, e := h.Write(ctx, []byte("abc"), 42)
			var want syscall.Errno
			if tc == "short" || tc == "overflow" {
				want = syscall.EIO
			}
			if e != want || want == 0 && n != 3 || want != 0 && n != 0 {
				t.Fatal(n, e)
			}
			if want != 0 {
				if _, e = h.Write(ctx, []byte("x"), 0); e != want {
					t.Fatal(e)
				}
			}
			if tc == "flush" {
				want = syscall.EIO
			}
			if h.Flush(ctx) != want || h.Flush(ctx) != want {
				t.Fatal("flush")
			}
			if tc == "fsync" {
				want = syscall.EIO
			}
			if h.Fsync(ctx, 0) != want {
				t.Fatal("sync")
			}
			if tc == "close" {
				want = syscall.EIO
			}
			if h.Release(ctx) != want || h.Release(ctx) != syscall.EBADF || calls != "wffsc" {
				t.Fatal(calls)
			}
		})
	}
}
func TestLocalErrors(t *testing.T) {
	h := testHandle(func(*pb.FsRequest) *pb.FsResponse { t.Fatal("unexpected call"); return nil })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e := h.Read(ctx, make([]byte, 1), 0); e != syscall.EINTR {
		t.Fatal(e)
	}
	if _, e := h.Read(t.Context(), make([]byte, 1), math.MaxInt64); e != syscall.EINVAL {
		t.Fatal(e)
	}
	if _, e := h.Write(t.Context(), []byte("long"), 0); e != syscall.EINVAL {
		t.Fatal(e)
	}
	h.read, h.write = false, false
	if _, e := h.Read(t.Context(), nil, 0); e != syscall.EBADF {
		t.Fatal(e)
	}
	if _, e := h.Write(t.Context(), nil, 0); e != syscall.EBADF {
		t.Fatal(e)
	}
}
