package native

import (
	"context"
	"os"
	"os/exec"
	"syscall"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
)

// StartAdapter consumes a device already mounted inside the private Git
// namespace. Only the trusted image binary receives the four descriptors.
func StartAdapter(ctx context.Context, device *os.File, ep *filepipe.Endpoint, l adapter.Launch) (*AdapterProcess, error) {
	return startAdapter(ctx, device, ep, l, adapterCommand(l))
}

func adapterCommand(l adapter.Launch) func(context.Context) *exec.Cmd {
	return func(run context.Context) *exec.Cmd {
		cmd := exec.CommandContext(run, "/usr/local/bin/ags-fuse")
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: l.UID, Gid: l.GID}}
		return cmd
	}
}
