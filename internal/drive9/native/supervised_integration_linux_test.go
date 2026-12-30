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
	pin                 bool
	ns                  *os.File
	pinErr              error
}

func (l *observedLeaf) launch(cmd *exec.Cmd) error {
	if err := l.processLeaf.launch(cmd); err != nil {
		return err
	}
	switch cmd.Path {
	case "/usr/local/bin/ags-init":
		l.initPID = cmd.Process.Pid
		if l.pin {
			// Capture before configuration, while init still has its original credentials.
			// Even a failed probe must let the supervisor wait for the started child.
			l.ns, l.pinErr = os.Open(fmt.Sprintf("/proc/%d/ns/mnt", l.initPID))
		}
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

func supervisedHTTP(ctx context.Context, path string, pin bool, files *kernelFiles, req CGI, ep *filepipe.Endpoint, launch adapter.Launch, limits LaunchLimits, in, out *os.File, gate *receive.Gate) error {
	if pin && gate != nil {
		return errors.New("namespace pin fixture requires read mode")
	}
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
	var leaf *observedLeaf
	checks := 0
	create := g.create

	g.create = func() (processControl, error) {
		c, err := create()
		if err != nil {
			return nil, err
		}
		leaf = &observedLeaf{processLeaf: c.(*processLeaf), pin: pin}
		base.name = leaf.name
		files.onHead = func() error {
			if err := leaf.checkMembers(); err != nil {
				return err
			}
			info, err := os.Lstat(fmt.Sprintf("/sys/fs/fuse/connections/%d", g.watch.id))
			if err != nil {
				return err
			}
			if g.watch.id == 0 || !info.IsDir() {
				return errors.New("missing live FUSE connection during HEAD")
			}
			return nil
		}
		return leaf, nil
	}
	err = pool.Run(ctx, "test", g, func(active context.Context) error {
		if gate != nil {
			return g.RunPush(active, req, ep, launch, limits, in, out, gate)
		}
		runErr := g.RunRead(active, req, ep, launch, limits, in, out)
		if !pin {
			return runErr
		}
		if leaf.ns == nil {
			return errors.Join(runErr, leaf.pinErr, errors.New("namespace pin failed"))
		}
		if runErr != nil {
			return errors.Join(runErr, leaf.ns.Close())
		}
		// Init and adapter have exited. Keep the mount namespace alive until
		// the first real cleanup lookup, then require a fresh lookup to succeed.
		exists := g.watch.exists
		closeDir := g.watch.closeDir
		release := sync.OnceValue(leaf.ns.Close)
		g.watch.closeDir = func() error { return errors.Join(release(), closeDir()) }
		g.watch.exists = func(id uint32) (bool, error) {
			present, e := exists(id)
			checks++
			if checks == 1 {
				pool.mu.Lock()
				charged := pool.active == 1 && pool.tenants["test"] == 1
				pool.mu.Unlock()
				if !charged || !present || id != g.watch.id {
					e = errors.Join(e, errors.New("pinned namespace lost connection or slot"))
				}
				e = errors.Join(e, release())
			}
			return present, e
		}
		return nil
	})
	if !errors.Is(err, ErrResidual) {
		err = errors.Join(err, base.closeParent())
	}
	if err != nil {
		return err
	}
	if pin && checks < 2 {
		return errors.New("missing post-release connection check")
	}
	if g.watch.id == 0 {
		return errors.New("missing FUSE connection ID")
	}
	if _, e := os.Lstat(fmt.Sprintf("/sys/fs/fuse/connections/%d", g.watch.id)); !errors.Is(e, unix.ENOENT) {
		return fmt.Errorf("FUSE connection removal unconfirmed: %v", e)
	}
	if base.name == "" || pool.active != 0 || pool.residual != 0 || !pool.Ready() {
		return errors.New("incomplete slot cleanup")
	}
	return nil
}
