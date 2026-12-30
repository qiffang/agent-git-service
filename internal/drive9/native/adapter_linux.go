package native

import (
	"context"
	"os"
	"os/exec"
	"strconv"
	"syscall"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	"github.com/ngaut/agent-git-service/internal/drive9/fdlimit"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
)

// StartAdapter consumes a device already mounted inside the private Git
// namespace. Only the trusted image binary receives the four descriptors.
func StartAdapter(ctx context.Context, device *os.File, ep *filepipe.Endpoint, l adapter.Launch, maxFD uint64) (*AdapterProcess, error) {
	return startAdapter(ctx, device, ep, l, adapterCommand(l, maxFD))
}

func adapterCommand(l adapter.Launch, maxFD uint64) func(context.Context) *exec.Cmd {
	if !fdlimit.Valid(maxFD) {
		return nil
	}
	return func(run context.Context) *exec.Cmd {
		cmd := exec.CommandContext(run, "/usr/local/bin/ags-fuse", strconv.FormatUint(maxFD, 10))
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: l.UID, Gid: l.GID}}
		return cmd
	}
}
