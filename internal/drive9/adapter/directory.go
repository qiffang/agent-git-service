package adapter

import (
	"context"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

type directory struct {
	fs.FileReaddirenter
	fs.FileSeekdirer
	fs.FileReleasedirer
	node *node
}

var _ fs.NodeOpendirHandler = (*node)(nil)
var _ fs.FileFsyncdirer = (*directory)(nil)

func (n *node) OpendirHandle(ctx context.Context, _ uint32) (fs.FileHandle, uint32, syscall.Errno) {
	ds, e := n.Readdir(ctx)
	if e != 0 {
		return nil, 0, e
	}
	list, ok := ds.(interface {
		fs.FileReaddirenter
		fs.FileSeekdirer
		fs.FileReleasedirer
	})
	if !ok {
		ds.Close()
		return nil, 0, syscall.EIO
	}
	return &directory{list, list, list, n}, 0, 0
}

func (d *directory) Fsyncdir(ctx context.Context, _ uint32) syscall.Errno {
	n := d.node
	n.tree.mu.Lock()
	defer n.tree.mu.Unlock()
	p, _, e := n.checked(ctx)
	if e != 0 {
		return e
	}
	_, e = n.tree.call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Fsync{Fsync: &pb.FsFsyncOp{RelPath: p}}})
	return e
}
