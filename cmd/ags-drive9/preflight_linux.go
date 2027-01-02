package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"sync/atomic"
	"time"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
	"golang.org/x/sys/unix"
)

// Advertise an empty repository through the production supervisor before
// listening. This exercises Git and the kernel without any tenant access.
func preflight(ctx context.Context, c config, parent *os.File, pool *native.Pool) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	group, err := pool.Supervise(parent, &baseGroup{})
	if err != nil {
		return err
	}
	return pool.Run(ctx, "startup", group, func(run context.Context) error {
		files := &emptyRepo{disk: c.disk}
		ep, ticket, err := filepipe.New(files)
		if err != nil {
			return err
		}
		in, err := os.Open(os.DevNull)
		if err != nil {
			return err
		}
		defer in.Close()
		r, out, err := os.Pipe()
		if err != nil {
			return err
		}
		defer r.Close()
		defer out.Close()
		launch := adapter.Launch{UID: c.limits.UID, GID: c.limits.GID, Ticket: ticket, Frame: 4096, IDBytes: c.limits.IDBytes}
		limits := native.LaunchLimits{TmpBytes: c.limits.TmpBytes, FileDescriptors: c.slot.FileDescriptors}
		done := make(chan error, 1)
		go func() { done <- group.RunRead(run, native.CGI{Discovery: true}, ep, launch, limits, in, out) }()
		stop := context.AfterFunc(run, func() { r.Close() })
		defer stop()
		raw, e := io.ReadAll(io.LimitReader(r, 65537))
		if e != nil || len(raw) > 65536 {
			cancel()
		}
		if err := errors.Join(<-done, e); err != nil {
			return err
		}
		if !files.read.Load() || !validAdvertisement(raw) {
			return errors.New("invalid startup advertisement")
		}
		return run.Err()
	})
}

func validAdvertisement(raw []byte) bool {
	headers, body, ok := bytes.Cut(raw, []byte("\r\n\r\n"))
	return ok && bytes.Contains(headers, []byte("Content-Type: application/x-git-upload-pack-advertisement")) && bytes.Contains(body, []byte("# service=git-upload-pack\n")) && bytes.HasSuffix(body, []byte("0000"))
}

// Only HEAD and empty objects/refs directories exist. Never forward calls.
type emptyRepo struct {
	disk bool
	next atomic.Uint64
	read atomic.Bool
}

func (f *emptyRepo) Call(_ context.Context, q *pb.FsRequest) (*pb.FsResponse, error) {
	const head = "ref: refs/heads/main\n"
	attr := &pb.FileAttr{LocalNodeId: "HEAD", Kind: pb.NodeKind_NODE_KIND_FILE, Mode: 0600, Nlink: 1, Size: int64(len(head))}
	switch {
	case q.GetStat() != nil:
		s := q.GetStat()
		if s.HandleId != 0 || s.RelPath == "HEAD" {
			return &pb.FsResponse{Attr: attr}, nil
		}
		switch s.RelPath {
		case "", "refs", "objects":
			return &pb.FsResponse{Attr: &pb.FileAttr{LocalNodeId: "root/" + s.RelPath, Mode: 0700, Nlink: 2, Kind: pb.NodeKind_NODE_KIND_DIR}}, nil
		}
		return &pb.FsResponse{Errno: int32(unix.ENOENT)}, nil
	case q.GetOpen() != nil && q.GetOpen().RelPath == "HEAD" && q.GetOpen().Flags == pb.OpenFlags_OPEN_RDONLY:
		return &pb.FsResponse{Attr: attr, HandleId: f.next.Add(1)}, nil
	case q.GetReadAt() != nil && q.GetReadAt().HandleId != 0 && q.GetReadAt().Offset >= 0:
		r := q.GetReadAt()
		start := min(r.Offset, int64(len(head)))
		end := min(start+int64(r.Length), int64(len(head)))
		if start == 0 && end > 0 {
			f.read.Store(true)
		}
		return &pb.FsResponse{Data: []byte(head[start:end]), Eof: end == int64(len(head))}, nil
	case f.disk && q.GetReadDir() != nil && q.GetReadDir().RelPath == "":
		dir := &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_DIR, Mode: 0700}
		return &pb.FsResponse{Entries: []*pb.DirEntry{{Name: "HEAD", Attr: attr}, {Name: "objects", Attr: dir}, {Name: "refs", Attr: dir}}}, nil
	case q.GetClose() != nil || q.GetFlush() != nil || q.GetReadDir() != nil:
		return &pb.FsResponse{}, nil
	}
	return nil, filepipe.ErrPipe
}
