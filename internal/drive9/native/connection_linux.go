package native

import (
	"errors"
	"os"
	"strconv"

	"golang.org/x/sys/unix"
)

// Linux fs/fuse/control.c names each connection with fc->dev.
func (w *connectionWatch) prepare() error {
	if err := w.openControl("/sys/fs/fuse/connections"); err != nil {
		return err
	}
	w.parent = func() error {
		info, err := os.Open("/proc/self/mountinfo")
		if err != nil {
			return err
		}
		return errors.Join(checkParentMounts(info, gitRoot), info.Close())
	}
	return w.parent()
}

func (w *connectionWatch) openControl(path string) error {
	if !w.claimed.CompareAndSwap(false, true) {
		return unix.EINVAL
	}
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	w.closeDir = dir.Close
	fd := int(dir.Fd())
	var fs unix.Statfs_t
	if err = unix.Fstatfs(fd, &fs); err != nil {
		return err
	}
	const fusectlMagic = 0x65735543
	if fs.Type != fusectlMagic {
		return unix.ENODEV
	}
	w.exists = func(id uint32) (bool, error) {
		return fuseConnection(int(dir.Fd()), id)
	}
	return nil
}
func fuseConnection(fd int, id uint32) (bool, error) {
	var st unix.Stat_t
	err := unix.Fstatat(fd, strconv.FormatUint(uint64(id), 10), &st, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR {
		return false, unix.EINVAL
	}
	return true, nil
}
