package native

import (
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// enterRuntime runs only after prepare and closing the device, in the
// dedicated, CGO-disabled init. Any failure requires immediate exit.
func (s mountSpec) enterRuntime() error {
	if os.Getpid() != 1 || s.UID == 0 || s.GID == 0 || s.UID == ^uint32(0) || s.GID == ^uint32(0) {
		return unix.EPERM
	}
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
