package native

import (
	"context"
	"os"
	"os/exec"
	"syscall"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"golang.org/x/sys/unix"
)

// RunRead consumes both child pipe ends, including on setup errors.
// The caller must reserve capacity, drain stdout concurrently, and
// independently verify cleanup before releasing the reservation.
func RunRead(ctx context.Context, req CGI, files *filepipe.Endpoint, launch adapter.Launch, tmpBytes uint64, in, out *os.File) error {
	if in != nil {
		defer in.Close()
	}
	if out != nil {
		defer out.Close()
	}
	job := readJob{request: req, files: files, launch: launch, mount: mountSpec{TmpBytes: tmpBytes}}
	for name, dest := range map[string]*uint64{"pid": &job.pid, "ipc": &job.ipc, "net": &job.network, "mnt": &job.mount.ParentMountNS} {
		id, err := namespaceID(name)
		if err != nil {
			return err
		}
		*dest = id
	}
	device, err := os.OpenFile("/dev/fuse", os.O_RDWR|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	return job.run(ctx, device, in, out, func(run context.Context) *exec.Cmd {
		cmd := exec.CommandContext(run, "/usr/local/bin/ags-init")
		cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: unix.CLONE_NEWNS | unix.CLONE_NEWPID | unix.CLONE_NEWNET | unix.CLONE_NEWIPC}
		return cmd
	}, adapterCommand(launch))
}
