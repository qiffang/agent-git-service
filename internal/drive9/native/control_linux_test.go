package native

import (
	"context"
	"errors"
	"os"
	"os/exec"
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
	path := os.Getenv("AGS_TEST_CGROUP_PARENT")
	if path == "" {
		t.Skip("requires an exclusively delegated cgroup v2 test parent")
	}
	parent, err := os.Open(path)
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
	g.attach(cmd.SysProcAttr)
	if err := cmd.Start(); err != nil {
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
