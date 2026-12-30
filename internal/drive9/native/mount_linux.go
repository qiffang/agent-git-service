package native

import (
	"fmt"
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

// Only the trusted PID 1 helper may stage this immutable image tree.
// Nothing below the tree can be selected by a request or a repository.
const gitRoot = "/usr/local/lib/ags-root"

// mountSpec contains no file-channel ticket. The parent opens /dev/fuse
// once and retains a duplicate for the adapter until this step completes.
type mountSpec struct {
	ParentMountNS uint64
	UID, GID      uint32
	Writable      uint8
	TmpBytes      uint64
}

func (s mountSpec) prepare(device *os.File) error {
	if device == nil || os.Getpid() != 1 {
		return unix.EPERM
	}
	defer runtime.KeepAlive(device)
	var ns, dev unix.Stat_t
	if err := unix.Stat("/proc/self/ns/mnt", &ns); err != nil {
		return err
	}
	if err := unix.Fstat(int(device.Fd()), &dev); err != nil {
		return err
	}
	if dev.Mode&unix.S_IFMT != unix.S_IFCHR || unix.Major(dev.Rdev) != 10 || unix.Minor(dev.Rdev) != 229 {
		return unix.ENODEV
	}
	return s.stage(ns.Ino, int(device.Fd()), func(src, target, typ string, flags uintptr, data string) error {
		var st unix.Stat_t
		if err := unix.Lstat(target, &st); err != nil {
			return err
		}
		if st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Uid != 0 || st.Mode&0022 != 0 {
			return unix.EPERM
		}
		return unix.Mount(src, target, typ, flags, data)
	})
}

// Any error terminates the private init. No further setup, command or
// retry is permitted in a partially constructed namespace.
func (s mountSpec) stage(current uint64, fd int, mount func(string, string, string, uintptr, string) error) error {
	if current == 0 || s.ParentMountNS == 0 || current == s.ParentMountNS {
		return unix.EPERM
	}
	if fd < 3 || s.UID == 0 || s.GID == 0 || s.UID == ^uint32(0) || s.GID == ^uint32(0) || s.Writable > 1 || s.TmpBytes == 0 || s.TmpBytes > 1<<63-1 {
		return unix.EINVAL
	}
	if err := mount("", "/", "", unix.MS_PRIVATE|unix.MS_REC, ""); err != nil {
		return err
	}
	// Nonrecursive bind excludes any nested mounts in the source tree.
	if err := mount(gitRoot, gitRoot, "", unix.MS_BIND, ""); err != nil {
		return err
	}
	const safe = unix.MS_NODEV | unix.MS_NOSUID
	if err := mount("", gitRoot, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY|safe, ""); err != nil {
		return err
	}
	tmp := fmt.Sprintf("mode=0700,uid=%d,gid=%d,size=%d", s.UID, s.GID, s.TmpBytes)
	if err := mount("tmpfs", gitRoot+"/tmp", "tmpfs", safe|unix.MS_NOEXEC, tmp); err != nil {
		return err
	}
	flags := uintptr(safe | unix.MS_NOEXEC)
	if s.Writable == 0 {
		flags |= unix.MS_RDONLY
	}
	opts := fmt.Sprintf("fd=%d,rootmode=40000,user_id=%d,group_id=%d", fd, s.UID, s.GID)
	return mount("ags", gitRoot+"/repo.git", "fuse", flags, opts)
}
