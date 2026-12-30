package native

import (
	"errors"
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

func TestConnectionControl(t *testing.T) {
	root := t.TempDir()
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
	if ok, err := fuseConnection(-1, 42); ok || !errors.Is(err, unix.EBADF) {
		t.Fatal(ok, err)
	}
}
