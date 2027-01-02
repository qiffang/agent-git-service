package native

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path"
	"regexp"
	"strconv"
	"strings"
	"syscall"

	"github.com/ngaut/agent-git-service/internal/drive9/repofs"
	"golang.org/x/sys/unix"
)

const diskLimit = 1 << 30

var packFile = regexp.MustCompile(`^pack-[0-9a-f]{40}\.(pack|idx)$`)
var loosePath = regexp.MustCompile(`^objects/[0-9a-f]{2}(/[0-9a-f]{38})?$`)

// Only data from the bound snapshot is staged. Never copy repository config,
// hooks, alternates or symlinks. Force even small pushes into a pack.
type diskRepo struct {
	remote    *repofs.FS
	root      *os.Root
	remaining int64
	entries   int
	existing  map[string]bool
}

func (d *diskRepo) snapshot(req CGI) error {
	// Protocol v2 upload discovery advertises capabilities only.
	if req.Discovery && !req.Receive && strings.Contains(":"+req.Protocol+":", ":version=2:") {
		if err := d.root.Mkdir("refs", 0700); err != nil {
			return err
		}
		info, err := d.remote.Lstat("HEAD")
		if err != nil {
			return err
		}
		return d.stageFile("HEAD", info)
	}
	return d.stage("")
}

func (d *diskRepo) stage(dir string) error {
	return d.remote.VisitDir(dir, func(info os.FileInfo) error {
		name := path.Join(dir, info.Name())
		d.entries++
		if d.entries > 65536 || len(name) > 4096 || strings.Count(name, "/") > 128 {
			return syscall.EFBIG
		}
		switch {
		case name == "HEAD", name == "packed-refs", name == "refs", strings.HasPrefix(name, "refs/"):
		case name == "objects", name == "objects/pack", loosePath.MatchString(name):
		case dir == "objects/pack" && packFile.MatchString(info.Name()):
		default:
			return nil
		}
		if info.IsDir() {
			if err := d.root.Mkdir(name, 0700); err != nil {
				return err
			}
			return d.stage(name)
		}
		return d.stageFile(name, info)
	})
}

func (d *diskRepo) stageFile(name string, info os.FileInfo) error {
	if !info.Mode().IsRegular() {
		return syscall.EINVAL
	}
	if info.Size() > d.remaining {
		return ErrSnapshotTooLarge
	}
	d.remaining -= info.Size()
	src, err := d.remote.Open(name)
	if err != nil {
		return err
	}
	dst, err := d.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return errors.Join(err, src.Close())
	}
	if path.Dir(name) == "objects/pack" {
		d.existing[info.Name()] = true
	}
	return copyFile(dst, src, info.Size())
}

func copyFile(dst io.WriteCloser, src io.ReadCloser, size int64) error {
	// Hide os.File.ReadFrom so the copy uses a full Drive9 frame.
	n, err := io.CopyBuffer(struct{ io.Writer }{dst}, io.LimitReader(src, size+1), make([]byte, min(size+1, 256<<10)))
	if n != size {
		err = errors.Join(err, io.ErrUnexpectedEOF)
	}
	return errors.Join(err, src.Close(), dst.Close())
}

// Called during proc-receive, before any ref can be published. Install the
// pack before its index, via immutable, no-replace Drive9 renames.
func (d *diskRepo) install(ctx context.Context) error {
	dir, err := d.root.OpenRoot("objects/pack")
	if err != nil {
		return err
	}
	defer dir.Close()
	listing, err := dir.Open(".")
	if err != nil {
		return err
	}
	defer listing.Close()
	// One receive-pack uploads at most one new pack. Check the pair and
	// combined size before opening a remote writer, even for a thin pack.
	names, err := listing.Readdirnames(65537)
	if err != nil && err != io.EOF {
		return err
	}
	if len(names) > 65536 {
		return syscall.EFBIG
	}
	pending := map[string]bool{}
	var prefix string
	budget := d.remaining
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.existing[name] || !packFile.MatchString(name) {
			continue
		}
		base := strings.TrimSuffix(name, path.Ext(name))
		if prefix != "" && prefix != base {
			return syscall.EINVAL
		}
		prefix = base
		pending[name] = true
		info, err := dir.Lstat(name)
		if err != nil || !info.Mode().IsRegular() || info.Size() > budget {
			return syscall.EFBIG
		}
		budget -= info.Size()
	}
	if prefix == "" {
		return nil
	}
	if (!pending[prefix+".idx"] && !d.existing[prefix+".idx"]) || (!pending[prefix+".pack"] && !d.existing[prefix+".pack"]) {
		return syscall.EINVAL
	}
	for _, ext := range []string{".pack", ".idx"} {
		name := prefix + ext
		if !d.existing[name] {
			if err := d.upload(dir, name); err != nil {
				return err
			}
		}
	}
	return nil
}

func (d *diskRepo) upload(dir *os.Root, name string) error {
	src, err := dir.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	info, err := src.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > d.remaining {
		src.Close()
		return syscall.EFBIG
	}
	d.remaining -= info.Size()
	tmp, err := d.remote.TempFile("objects/pack", "tmp_pack_")
	if err != nil {
		src.Close()
		return err
	}
	if err = copyFile(tmp, src, info.Size()); err == nil {
		err = d.remote.Rename(tmp.Name(), "objects/pack/"+name)
	}
	if err != nil {
		_ = d.remote.Remove(tmp.Name())
	}
	return err
}

func (j httpJob) runDisk(ctx context.Context, dir string, limits LaunchLimits, in, out *os.File) error {
	remote, err := j.files.TakeFS(ctx, j.launch.Ticket, int(j.launch.Frame), j.launch.Writable == 1)
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	d := diskRepo{remote: remote, root: root, remaining: diskLimit, existing: map[string]bool{}}
	if err = d.snapshot(j.request); err != nil {
		if err == ErrSnapshotTooLarge {
			return err
		}
		return atStage("disk.snapshot", err)
	}
	if limits.SnapshotReady != nil {
		close(limits.SnapshotReady)
	}
	if err = root.MkdirAll("objects/pack", 0700); err != nil {
		return err
	}
	if err = root.WriteFile("config", []byte("[core]\n bare = true\n bigFileThreshold = 16m\n[receive]\n unpackLimit = 1\n[pack]\n threads = 2\n writeReverseIndex = false\n"), 0600); err != nil {
		return err
	}
	device, err := root.Open(".")
	if err != nil {
		return err
	}
	j.install = d.install
	j.limits = diskLimits{d.fileLimit(j.gate != nil), limits.MemoryBytes, limits.Processes}
	return j.run(ctx, device, in, out, func(run context.Context) *exec.Cmd {
		cmd := exec.CommandContext(run, "/usr/local/bin/ags-init", strconv.FormatUint(limits.FileDescriptors, 10))
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Cloneflags:  unix.CLONE_NEWUSER | unix.CLONE_NEWNS | unix.CLONE_NEWPID | unix.CLONE_NEWNET | unix.CLONE_NEWIPC,
			UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Geteuid(), Size: 1}},
			GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getegid(), Size: 1}},
		}
		return cmd
	}, nil)
}

func (d *diskRepo) fileLimit(push bool) uint64 {
	if !push {
		return diskLimit
	}
	// Index-pack writes a pack and an index before proc-receive can
	// validate their total. Reserve room for both while Git is running.
	return uint64(d.remaining / 2)
}
