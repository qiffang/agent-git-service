package native

import (
	"os"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// enterRuntime runs only after prepare and closing the device, in the
// dedicated, CGO-disabled init. Any failure requires immediate exit.
func (s mountSpec) enterRuntime() error {
	if os.Getpid() != 1 || s.UID == 0 || s.GID == 0 || s.UID == ^uint32(0) || s.GID == ^uint32(0) {
		return unix.EPERM
	}
	if err := pivot(); err != nil {
		return err
	}
	if err := syscall.Setgroups(nil); err != nil {
		return err
	}
	uid, gid := int(s.UID), int(s.GID)
	if err := syscall.Setresgid(gid, gid, gid); err != nil {
		return err
	}
	if err := syscall.Setresuid(uid, uid, uid); err != nil {
		return err
	}
	return s.checkIdentity()
}
func pivot() error {
	if err := unix.Chdir(gitRoot); err != nil {
		return err
	}
	// Stack the old root on the new one and detach it via the saved cwd.
	if err := unix.PivotRoot(".", "."); err != nil {
		return err
	}
	if err := unix.Unmount(".", unix.MNT_DETACH); err != nil {
		return err
	}
	if err := unix.Chdir("/"); err != nil {
		return err
	}

	// Go may schedule subsequent process creation on any OS thread.
	// Require no_new_privs on all threads and never fall back to one.
	if _, _, errno := syscall.AllThreadsSyscall6(unix.SYS_PRCTL, unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0, 0); errno != 0 {
		return errno
	}
	return nil
}

// UID 0 here maps only to the non-root caller. Do not let exec of Git
// reacquire namespace capabilities via its namespace-local root identity.
func (s mountSpec) enterDisk(device *os.File, limits diskLimits) error {
	ns, err := namespaceID("mnt")
	if err != nil || limits.FileBytes > diskLimit || ns == s.ParentMountNS || os.Geteuid() != 0 || os.Getegid() != 0 {
		return unix.EPERM
	}
	st, err := device.Stat()
	if err != nil || !st.IsDir() || device.Fd() != 3 {
		return unix.EINVAL
	}
	if err = s.mountTree(3, true, unix.Mount); err != nil {
		return err
	}
	mounted, err := os.Stat(gitRoot + "/repo.git")
	if err != nil || !os.SameFile(st, mounted) {
		return unix.EPERM
	}
	if err = device.Close(); err != nil {
		return err
	}
	if err = pivot(); err != nil {
		return err
	}
	const noRootLocked = 1 | 2 // SECBIT_NOROOT | SECBIT_NOROOT_LOCKED
	if _, _, e := syscall.AllThreadsSyscall6(unix.SYS_PRCTL, unix.PR_SET_SECUREBITS, noRootLocked, 0, 0, 0, 0); e != 0 {
		return e
	}
	if err = limits.apply(); err != nil {
		return err
	}
	var caps [2]unix.CapUserData
	hdr := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	_, _, e := syscall.AllThreadsSyscall(unix.SYS_CAPSET, uintptr(unsafe.Pointer(&hdr)), uintptr(unsafe.Pointer(&caps)), 0)
	if e != 0 {
		return e
	}
	return nil
}

func (s diskLimits) apply() error {
	if s.MemoryBytes == 0 || s.Processes == 0 {
		return unix.EINVAL
	}
	for _, r := range []struct {
		resource int
		limit    uint64
	}{
		{unix.RLIMIT_FSIZE, s.FileBytes}, {unix.RLIMIT_DATA, s.MemoryBytes}, {unix.RLIMIT_NPROC, s.Processes},
	} {
		if err := unix.Setrlimit(r.resource, &unix.Rlimit{Cur: r.limit, Max: r.limit}); err != nil {
			return err
		}
	}
	return nil
}

func (s mountSpec) checkIdentity() error {
	groups, err := unix.Getgroups()
	if err != nil {
		return err
	}
	u, e, saved := unix.Getresuid()
	g, eg, sg := unix.Getresgid()
	if len(groups) != 0 || u == 0 || g == 0 || u != int(s.UID) || u != e || u != saved || g != int(s.GID) || g != eg || g != sg {
		return unix.EPERM
	}
	n, err := unix.PrctlRetInt(unix.PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0)
	if err != nil {
		return err
	}
	if n != 1 {
		return unix.EPERM
	}
	var caps [2]unix.CapUserData
	hdr := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	if err := unix.Capget(&hdr, &caps[0]); err != nil {
		return err
	}
	if caps != ([2]unix.CapUserData{}) {
		return unix.EPERM
	}
	return nil
}
