package native

import (
	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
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
		p, err := testAdapter(t.Context(), dev, nil, adapter.Launch{}, adapterCommand(adapter.Launch{}, n))
		if p != nil || err != syscall.EINVAL || dev.Fd() != ^uintptr(0) {
			t.Fatal("adapter cleanup", err)
		}
	}
}

func TestNilSupervisorClosesPipes(t *testing.T) {
	var g *Supervised
	for _, push := range []bool{true, false} {
		in, out, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		l := LaunchLimits{FileDescriptors: 128, TmpBytes: 4096}
		if push {
			err = g.RunPush(t.Context(), CGI{Receive: true}, nil, adapter.Launch{}, l, in, out, new(receive.Gate))
		} else {
			err = g.RunRead(t.Context(), CGI{}, nil, adapter.Launch{}, l, in, out)
		}
		if err != syscall.EINVAL || in.Fd() != ^uintptr(0) || out.Fd() != ^uintptr(0) {
			t.Fatal(push, err)
		}
	}
}
