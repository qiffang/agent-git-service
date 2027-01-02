package native

import (
	"crypto/rand"
	"errors"
	"io"
	"os"
	"os/exec"
	"syscall"

	"golang.org/x/sys/unix"
)

// processLeaf owns a new child of a trusted, exclusively delegated v2
// directory. Keep the descriptors alive until both helpers have been
// reaped and all kill calls have returned.
type processLeaf struct {
	parent, dir *os.File
	name        string
}

// CheckCgroupParent checks the borrowed descriptor without creating any
// groups. Write delegation and cleanup controls are tested on each new leaf.
func CheckCgroupParent(parent *os.File) error {
	if parent == nil {
		return unix.EINVAL
	}
	info, err := parent.Stat()
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return unix.EINVAL
	}
	var st unix.Statfs_t
	if err := unix.Fstatfs(int(parent.Fd()), &st); err != nil {
		return err
	}
	if st.Type != unix.CGROUP2_SUPER_MAGIC {
		return unix.EINVAL
	}
	return nil
}

func newProcessLeaf(parent *os.File, r Resources) (*processLeaf, error) {
	if parent == nil || r.MemoryBytes == 0 || r.Processes == 0 {
		return nil, unix.EINVAL
	}
	if err := CheckCgroupParent(parent); err != nil {
		return nil, err
	}
	g := &processLeaf{parent: parent, name: "ags-" + rand.Text()}
	if err := unix.Mkdirat(int(parent.Fd()), g.name, 0700); err != nil {
		return nil, atStage("cgroup.mkdir", err)
	}
	fd, err := unix.Openat(int(parent.Fd()), g.name, unix.O_DIRECTORY|unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err == nil {
		g.dir = os.NewFile(uintptr(fd), g.name)
		err = configureLeaf(r, g.write, g.read)
		if err == nil {
			err = probeLeaf(g.read, g.writable)
		}
	}
	if err != nil {
		return nil, atStage("cgroup.configure", rollbackLeaf(err, g.remove, g.closeDir))
	}
	return g, nil
}

func (g *processLeaf) open(name string, flags int) (*os.File, error) {
	fd, e := unix.Openat(int(g.dir.Fd()), name, flags|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if e != nil {
		return nil, e
	}
	return os.NewFile(uintptr(fd), name), nil
}
func (g *processLeaf) writable(name string) error {
	f, err := g.open(name, unix.O_WRONLY)
	if err != nil {
		return err
	}
	return f.Close()
}

func (g *processLeaf) write(name, value string) error {
	f, e := g.open(name, unix.O_WRONLY)
	if e != nil {
		return e
	}
	_, err := f.WriteString(value)
	return errors.Join(err, f.Close())
}
func (g *processLeaf) read(name string) (string, error) {
	f, e := g.open(name, unix.O_RDONLY)
	if e != nil {
		return "", e
	}
	b, err := io.ReadAll(io.LimitReader(f, 4097))
	if len(b) > 4096 {
		err = errors.Join(err, unix.EOVERFLOW)
	}
	return string(b), errors.Join(err, f.Close())
}

// attach requests atomic placement at clone time. Never move a running PID.
func (g *processLeaf) attach(attr *syscall.SysProcAttr) {
	attr.UseCgroupFD = true
	attr.CgroupFD = int(g.dir.Fd())
}
func (g *processLeaf) kill() error { return g.write("cgroup.kill", "1") }
func (g *processLeaf) verify() error {
	events, err := g.read("cgroup.events")
	if err != nil {
		return errors.Join(ErrResidual, err)
	}
	return checkEmpty(events)
}

func (g *processLeaf) closeDir() error {
	if g.dir == nil {
		return nil
	}
	err := g.dir.Close()
	g.dir = nil
	return err
}
func (g *processLeaf) remove() error {
	if g.name == "" {
		return nil
	}
	if err := unix.Unlinkat(int(g.parent.Fd()), g.name, unix.AT_REMOVEDIR); err != nil {
		return errors.Join(ErrResidual, err)
	}
	g.name = ""
	if err := g.closeDir(); err != nil {
		return errors.Join(ErrResidual, err)
	}
	return nil
}

func (p *Pool) CheckParent(parent *os.File) error {
	if p.disk {
		info, err := parent.Stat()
		if err != nil || !info.IsDir() || os.Geteuid() == 0 || os.Getegid() == 0 {
			return unix.EPERM
		}
		return nil
	}
	return CheckCgroupParent(parent)
}

// Supervise borrows the delegated parent for the full pool lifetime,
// including delayed cleanup after a request returns.
func (p *Pool) Supervise(parent *os.File, base Group) (*Supervised, error) {
	if p == nil || parent == nil || base == nil {
		return nil, unix.EINVAL
	}
	if p.disk {
		if err := p.CheckParent(parent); err != nil {
			return nil, err
		}
		return &Supervised{base: base, scratch: parent.Name()}, nil
	}
	return &Supervised{base: base, create: func() (processControl, error) {
		leaf, err := newProcessLeaf(parent, p.Reservation())
		if err != nil {
			return nil, err
		}
		return leaf, nil
	}}, nil
}

func (g *processLeaf) launch(cmd *exec.Cmd) error {
	if cmd.SysProcAttr == nil {
		return unix.EINVAL
	}
	g.attach(cmd.SysProcAttr)
	return cmd.Start()
}
