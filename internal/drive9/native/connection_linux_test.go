package native

import (
	"errors"
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

func TestConnectionControl(t *testing.T) {
	parent := t.TempDir()
	root := parent + "/connections"
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	var w connectionWatch
	if err := w.openControl(root); !errors.Is(err, unix.ENODEV) {
		t.Fatal(err)
	}
	if err := w.openControl(root); !errors.Is(err, unix.EINVAL) {
		t.Fatal(err)
	}
	if err := w.verifyGone(); err != nil {
		t.Fatal(err)
	}
	d, err := os.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	fd := int(d.Fd())
	if ok, err := fuseConnection(fd, 42); ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := os.Mkdir(root+"/42", 0700); err != nil {
		t.Fatal(err)
	}
	if ok, err := fuseConnection(fd, 42); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := os.Symlink("42", root+"/43"); err != nil {
		t.Fatal(err)
	}
	if ok, err := fuseConnection(fd, 43); ok || !errors.Is(err, unix.EINVAL) {
		t.Fatal(ok, err)
	}
	// Replacing the pathname must not hide the live entry on the pinned directory.
	if err := os.Rename(root, parent+"/original"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	if ok, err := fuseConnection(fd, 42); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := os.Remove(parent + "/original/42"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(root+"/42", 0700); err != nil {
		t.Fatal(err)
	}
	if ok, err := fuseConnection(fd, 42); ok || err != nil {
		t.Fatal(ok, err)
	}
	if ok, err := fuseConnection(-1, 42); ok || !errors.Is(err, unix.EBADF) {
		t.Fatal(ok, err)
	}
}
