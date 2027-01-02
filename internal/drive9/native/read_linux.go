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
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"golang.org/x/sys/unix"
)

// RunRead consumes both child pipe ends, including on setup errors.
// The caller must reserve capacity, drain stdout concurrently, and
// independently verify cleanup before releasing the reservation.
func (g *Supervised) RunRead(ctx context.Context, req CGI, files *filepipe.Endpoint, launch adapter.Launch, limits LaunchLimits, in, out *os.File) error {
	if g == nil {
		return runHTTP("", nil, nil, ctx, req, files, launch, limits, in, out, nil)
	}
	return runHTTP(g.workDir, g.launch, &g.watch, ctx, req, files, launch, limits, in, out, nil)
}

// RunPush requires a live Gate. Spool stdout privately until Gate.Report
// verifies the result after successful exit and cleanup.
func (g *Supervised) RunPush(ctx context.Context, req CGI, files *filepipe.Endpoint, launch adapter.Launch, limits LaunchLimits, in, out *os.File, gate *receive.Gate) error {
	if g == nil || gate == nil || !req.Receive || req.Discovery {
		if in != nil {
			in.Close()
		}
		if out != nil {
			out.Close()
		}
		return syscall.EINVAL
	}
	return runHTTP(g.workDir, g.launch, &g.watch, ctx, req, files, launch, limits, in, out, gate)
}
func runHTTP(workDir string, start func(*exec.Cmd) error, watch *connectionWatch, ctx context.Context, req CGI, files *filepipe.Endpoint, launch adapter.Launch, limits LaunchLimits, in, out *os.File, gate *receive.Gate) error {
	if in != nil {
		defer in.Close()
	}
	if out != nil {
		defer out.Close()
	}
	if start == nil || !fdlimit.Valid(limits.FileDescriptors) {
		return syscall.EINVAL
	}
	if watch != nil && workDir == "" {
		if err := watch.prepare(); err != nil {
			return atStage("fuse.control", err)
		}
	}
	job := httpJob{watch: watch, startCmd: start, gate: gate, request: req, files: files, launch: launch, mount: mountSpec{Writable: launch.Writable, TmpBytes: limits.TmpBytes}}
	for name, dest := range map[string]*uint64{"pid": &job.pid, "ipc": &job.ipc, "net": &job.network, "mnt": &job.mount.ParentMountNS} {
		id, err := namespaceID(name)
		if err != nil {
			return err
		}
		*dest = id
	}
	if workDir != "" {
		return job.runDisk(ctx, workDir, limits, in, out)
	}
	device, err := os.OpenFile("/dev/fuse", os.O_RDWR|unix.O_NOFOLLOW, 0)
	if err != nil {
		return atStage("fuse.open", err)
	}
	return job.run(ctx, device, in, out, func(run context.Context) *exec.Cmd {
		cmd := exec.CommandContext(run, "/usr/local/bin/ags-init", strconv.FormatUint(limits.FileDescriptors, 10))
		cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: unix.CLONE_NEWNS | unix.CLONE_NEWPID | unix.CLONE_NEWNET | unix.CLONE_NEWIPC}
		return cmd
	}, adapterCommand(launch, limits.FileDescriptors))
}
