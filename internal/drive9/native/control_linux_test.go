package native

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestRejectOrdinaryDirectory(t *testing.T) {
	d, e := os.Open(t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	defer d.Close()
	if g, err := newProcessLeaf(d, Resources{Processes: 64, MemoryBytes: 128 << 20}); g != nil || !errors.Is(err, syscall.EINVAL) {
		t.Fatal(g, err)
	}
}

func TestProcessLeaf(t *testing.T) {
	if os.Getenv("AGS_LEAF_CHILD") == "1" {
		time.Sleep(time.Minute)
		return
	}
	parent, err := os.Open(testCgroupParent(t))
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	g, err := newProcessLeaf(parent, Resources{Processes: 64, MemoryBytes: 256 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := g.remove(); err != nil {
			t.Error(err)
		}
	}()
	if err := g.verify(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProcessLeaf$")
	cmd.Env = []string{"AGS_LEAF_CHILD=1"}
	cmd.SysProcAttr = &syscall.SysProcAttr{}
	if err := g.launch(cmd); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
	}()
	populated, err := g.read("cgroup.events")
	if err != nil || !strings.Contains("\n"+populated, "\npopulated 1\n") || !errors.Is(g.verify(), ErrResidual) {
		t.Fatal(populated, err)
	}
	if err := g.kill(); err != nil {
		t.Fatal(err)
	}
	var exit *exec.ExitError
	if err := cmd.Wait(); !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL || ctx.Err() != nil {
		t.Fatal(err, ctx.Err())
	}
	for {
		if err := g.verify(); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestRemoveRetriesWithOpenLeaf(t *testing.T) {
	path := t.TempDir()
	parent, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	dir, err := os.MkdirTemp(path, "leaf")
	if err != nil {
		t.Fatal(err)
	}
	d, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	g := &processLeaf{parent: parent, name: filepath.Base(dir), dir: d}
	defer g.closeDir()
	for name, data := range map[string]string{"cgroup.events": "populated 0\n", "cgroup.kill": ""} {
		if err := os.WriteFile(dir+"/"+name, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := probeLeaf(g.read, g.writable); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(dir + "/cgroup.kill"); err != nil || len(data) != 0 {
		t.Fatal("preflight wrote kill", data, err)
	}
	if !errors.Is(g.remove(), ErrResidual) || g.verify() != nil || g.kill() != nil {
		t.Fatal("lost handle after failed removal")
	}
	for _, name := range []string{"cgroup.events", "cgroup.kill"} {
		if err := os.Remove(dir + "/" + name); err != nil {
			t.Fatal(err)
		}
	}
	if g.remove() != nil || g.dir != nil || d.Fd() != ^uintptr(0) || g.remove() != nil {
		t.Fatal("retry or duplicate close")
	}
}

func TestCgroupParentDescriptor(t *testing.T) {
	if !errors.Is(CheckCgroupParent(nil), syscall.EINVAL) {
		t.Fatal("nil parent")
	}
	f, err := os.CreateTemp(t.TempDir(), "regular")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if !errors.Is(CheckCgroupParent(f), syscall.EINVAL) {
		t.Fatal("regular file")
	}
	d, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(CheckCgroupParent(d), os.ErrClosed) {
		t.Fatal("closed parent")
	}
}
