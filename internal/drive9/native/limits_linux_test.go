package native

import (
	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	"os"
	"syscall"
	"testing"
)

func TestInvalidDescriptorLimitConsumesFiles(t *testing.T) {
	for _, n := range []uint64{9, ^uint64(0)} {
		if adapterCommand(adapter.Launch{}, n) != nil {
			t.Fatal("adapter command created", n)
		}
		in, out, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		err = new(Supervised).RunRead(t.Context(), CGI{}, nil, adapter.Launch{}, LaunchLimits{TmpBytes: 4096, FileDescriptors: n}, in, out)
		if err != syscall.EINVAL || in.Fd() != ^uintptr(0) || out.Fd() != ^uintptr(0) {
			t.Fatal("read cleanup", err)
		}
		dev, err := os.Open(os.DevNull)
		if err != nil {
			t.Fatal(err)
		}
		p, err := StartAdapter(t.Context(), dev, nil, adapter.Launch{}, n)
		if p != nil || err != syscall.EINVAL || dev.Fd() != ^uintptr(0) {
			t.Fatal("adapter cleanup", err)
		}
	}
}
