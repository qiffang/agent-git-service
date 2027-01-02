package native

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"
)

func TestConnectionID(t *testing.T) {
	const line = "42 1 0:123 / /repo.git rw,nodev - fuse ags rw\n"
	if id, err := connectionID(strings.NewReader("1 0 8:1 / / rw - ext4 /dev/root rw\n"+line), "/repo.git"); err != nil || id != 123 {
		t.Fatal(id, err)
	}
	for _, s := range []string{"", line + line, "broken\n", strings.Replace(line, "/repo.git", "/tmp", 1), strings.Replace(line, "fuse", "tmpfs", 1), strings.Replace(line, "ags", "other", 1)} {
		if _, err := connectionID(strings.NewReader(s), "/repo.git"); err == nil {
			t.Fatal(s)
		}
	}
	for _, dev := range []string{"0:0", "0:01", "0:1048576", "1:123", "0:-1", "x"} {
		if _, err := connectionID(strings.NewReader(strings.Replace(line, "0:123", dev, 1)), "/repo.git"); err == nil {
			t.Fatal(dev)
		}
	}
}

func TestMountReady(t *testing.T) {
	d := [32]byte{1}
	b := mountReady(d, 123)
	if id, err := readMountReady(bytes.NewReader(b), d); id != 123 || err != nil {
		t.Fatal(id, err)
	}
	for _, v := range [][]byte{b[:32], b[:35], append(b, 0), mountReady(d, 0), mountReady(d, 1<<20), mountReady([32]byte{2}, 123)} {
		if _, err := readMountReady(bytes.NewReader(v), d); err == nil {
			t.Fatalf("%x", v)
		}
	}
}

func TestConnectionWatch(t *testing.T) {
	for _, mode := range []string{"early", "unconfirmed", "gone", "delayed", "held", "unreadable", "close"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls, closed := 0, 0
				w := connectionWatch{pending: mode != "early", closeDir: func() error {
					closed++
					if mode == "close" {
						return io.ErrClosedPipe
					}
					return nil
				}, exists: func(id uint32) (bool, error) {
					calls++
					if id != 42 {
						t.Fatal(id)
					}
					if calls == 1 {
						return mode != "unconfirmed", nil
					}
					if mode == "unreadable" {
						return false, io.ErrClosedPipe
					}
					return mode == "held" || mode == "delayed" && calls < 4, nil
				}}
				if w.pending && (w.observe(42) != nil) != (mode == "unconfirmed") {
					t.Fatal("observe")
				}
				start := time.Now()
				err := w.verifyGone()
				success := mode == "early" || mode == "gone" || mode == "delayed"
				if closed != 1 || (err == nil) != success {
					t.Fatal(closed, err)
				}
				if mode == "held" && (!errors.Is(err, ErrResidual) || time.Since(start) != 30*time.Second) {
					t.Fatal("held connection released")
				}
				if mode == "delayed" && calls != 4 {
					t.Fatal(calls)
				}
			})
		})
	}
}

func TestParentMounts(t *testing.T) {
	const root = "/usr/local/lib/ags-root"
	const base = "1 0 8:1 / / rw - ext4 /dev/root rw\n"
	mount := func(target string) string { return "2 1 0:2 / " + target + " rw shared:1 - tmpfs tmpfs rw\n" }
	if err := checkParentMounts(strings.NewReader(base+mount(root+"-other/tmp")), root); err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"", "/tmp", "/repo.git", "/run/ags", "/other/nested"} {
		if err := checkParentMounts(strings.NewReader(base+mount(root+suffix)), root); !errors.Is(err, ErrResidual) {
			t.Fatal(suffix, err)
		}
	}
	for _, data := range []string{"", mount("/elsewhere"), base + "malformed\n", base + mount("relative"), base + "1 0 8:1 / / rw - ext4\n"} {
		if checkParentMounts(strings.NewReader(data), root) == nil {
			t.Fatal(data)
		}
	}
	if err := checkParentMounts(io.MultiReader(strings.NewReader(base), iotest.ErrReader(io.ErrClosedPipe)), root); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
}

func TestParentMountBlocksRelease(t *testing.T) {
	checks := 0
	w := connectionWatch{pending: true, parent: func() error { checks++; return ErrResidual }, exists: func(uint32) (bool, error) { return checks == 0, nil }}
	if !errors.Is(w.observe(42), ErrResidual) || w.id != 42 {
		t.Fatal("accepted visible mount or lost connection identity")
	}
	if !errors.Is(w.verifyGone(), ErrResidual) || checks != 2 {
		t.Fatal("accepted remaining parent mount", checks)
	}
}
