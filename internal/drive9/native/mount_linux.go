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
		if target == gitRoot+"/dev/null" {
			if err := checkNullMount(flags); err != nil {
				return err
			}
			return unix.Mount(src, target, typ, flags, data)
		}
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
	const null = gitRoot + "/dev/null"
	if err := mount("/dev/null", null, "", unix.MS_BIND, ""); err != nil {
		return err
	}
	if err := mount("", null, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_NOSUID|unix.MS_NOEXEC, ""); err != nil {
		return err
	}
	tmp := fmt.Sprintf("mode=0700,uid=%d,gid=%d,size=%d", s.UID, s.GID, s.TmpBytes)
	if err := mount("tmpfs", gitRoot+"/tmp", "tmpfs", safe|unix.MS_NOEXEC, tmp); err != nil {
		return err
	}
	if s.Writable == 1 {
		opts := fmt.Sprintf("mode=0700,uid=%d,gid=%d,size=4096", s.UID, s.GID)
		if err := mount("tmpfs", gitRoot+"/run/ags", "tmpfs", safe|unix.MS_NOEXEC, opts); err != nil {
			return err
		}
	}
	flags := uintptr(safe | unix.MS_NOEXEC)
	if s.Writable == 0 {
		flags |= unix.MS_RDONLY
	}
	opts := fmt.Sprintf("fd=%d,rootmode=40000,user_id=%d,group_id=%d", fd, s.UID, s.GID)
	return mount("ags", gitRoot+"/repo.git", "fuse", flags, opts)
}

// Git opens /dev/null read-write even with all three standard streams set.
// Only this inode may be a device in the immutable runtime.
func checkNullMount(flags uintptr) error {
	const dir = gitRoot + "/dev"
	var parent, dst, src unix.Stat_t
	if err := unix.Lstat(dir, &parent); err != nil {
		return err
	}
	if !safeNullTarget(parent, unix.S_IFDIR) {
		return unix.EPERM
	}
	if err := unix.Lstat(dir+"/null", &dst); err != nil {
		return err
	}
	if flags&unix.MS_REMOUNT != 0 {
		return requireNull(dst)
	}
	if !safeNullTarget(dst, unix.S_IFREG) {
		return unix.EPERM
	}
	if err := unix.Lstat("/dev/null", &src); err != nil {
		return err
	}
	if err := requireNull(src); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	if len(entries) != 1 || entries[0].Name() != "null" {
		return unix.EPERM
	}
	return nil
}

func requireNull(st unix.Stat_t) error {
	if st.Mode&unix.S_IFMT != unix.S_IFCHR || unix.Major(st.Rdev) != 1 || unix.Minor(st.Rdev) != 3 {
		return unix.EPERM
	}
	return nil
}

func safeNullTarget(st unix.Stat_t, kind uint32) bool {
	return st.Mode&unix.S_IFMT == kind && st.Uid == 0 && st.Mode&0022 == 0
}
