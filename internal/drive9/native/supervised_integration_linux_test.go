//go:build drive9_fuse

package native

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"golang.org/x/sys/unix"
)

// Record the actual child IDs after successful clone. Both are blocked
// waiting for configuration when launch returns.
type observedLeaf struct {
	*processLeaf
	initPID, adapterPID int
}

func (l *observedLeaf) launch(cmd *exec.Cmd) error {
	if err := l.processLeaf.launch(cmd); err != nil {
		return err
	}
	switch cmd.Path {
	case "/usr/local/bin/ags-init":
		l.initPID = cmd.Process.Pid
	case "/usr/local/bin/ags-fuse":
		l.adapterPID = cmd.Process.Pid
	}
	return nil
}

// A HEAD read blocks Git inside this operation's private FUSE mount.
// Require both known helpers and a distinct descendant in the same leaf.
func (l *observedLeaf) checkMembers() error {
	raw, err := l.read("cgroup.procs")
	if err != nil {
		return err
	}
	return checkLeafMembers(raw, l.initPID, l.adapterPID, os.Getpid())
}

// The pool may finish teardown after the handler returns. Only close
// the delegated parent after the leaf has been disposed.
type fixtureBase struct {
	group
	parent      *os.File
	name        string
	closeParent func() error
}

func (b *fixtureBase) Verify() error {
	err := b.group.Verify()
	if b.name != "" {
		var st unix.Stat_t
		if e := unix.Fstatat(int(b.parent.Fd()), b.name, &st, unix.AT_SYMLINK_NOFOLLOW); !errors.Is(e, unix.ENOENT) {
			err = errors.Join(err, fmt.Errorf("leaf removal unconfirmed: %v", e))
		}
	}
	return errors.Join(err, b.closeParent())
}

func supervisedHTTP(ctx context.Context, path string, files *kernelFiles, req CGI, ep *filepipe.Endpoint, launch adapter.Launch, limits LaunchLimits, in, out *os.File, gate *receive.Gate) error {
	resources := Resources{MemoryBytes: 256 << 20, Processes: 64, FileDescriptors: limits.FileDescriptors, TmpBytes: 16 << 20, BytesPerSecond: 1 << 20}
	pool, err := NewPool(resources, resources)
	if err != nil {
		return err
	}
	parent, err := os.Open(path)
	if err != nil {
		return err
	}
	base := &fixtureBase{parent: parent, closeParent: sync.OnceValue(parent.Close)}
	g, err := pool.Supervise(parent, base)
	if err != nil {
		return errors.Join(err, parent.Close())
	}
	create := g.create

	g.create = func() (processControl, error) {
		c, err := create()
		if err != nil {
			return nil, err
		}
		leaf := &observedLeaf{processLeaf: c.(*processLeaf)}
		base.name = leaf.name
		files.onHead = leaf.checkMembers
		return leaf, nil
	}
	err = pool.Run(ctx, "test", g, func(active context.Context) error {
		if gate != nil {
			return g.RunPush(active, req, ep, launch, limits, in, out, gate)
		}
		return g.RunRead(active, req, ep, launch, limits, in, out)
	})
	if !errors.Is(err, ErrResidual) {
		err = errors.Join(err, base.closeParent())
	}
	if err != nil {
		return err
	}
	if base.name == "" || pool.active != 0 || pool.residual != 0 || !pool.Ready() {
		return errors.New("incomplete slot cleanup")
	}
	return nil
}
