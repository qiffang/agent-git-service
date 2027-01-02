// The trusted launcher mounts /dev/fuse in the operation namespace.
// This process only serves the inherited device. It never runs Git.
package main

import (
	"context"
	"net"
	"os"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	"github.com/ngaut/agent-git-service/internal/drive9/fdlimit"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"golang.org/x/sys/unix"
)

func main() {
	if fdlimit.Apply(os.Args[1:]) != nil {
		os.Exit(1)
	}
	if run() != nil {
		os.Exit(1)
	}
}

func run() error {
	var st unix.Stat_t
	if err := unix.Fstat(3, &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFCHR || unix.Major(st.Rdev) != 10 || unix.Minor(st.Rdev) != 229 {
		return syscall.ENODEV
	}
	socket, config, ready := os.NewFile(4, "channel"), os.NewFile(5, "config"), os.NewFile(6, "ready")
	if socket == nil || config == nil || ready == nil {
		return syscall.EBADF
	}
	defer ready.Close()
	l, e := adapter.ReadLaunch(config)
	config.Close()
	if e != nil {
		return e
	}
	options, e := l.Options()
	if e != nil {
		return e
	}
	conn, e := net.FileConn(socket)
	socket.Close()
	if e != nil {
		return e
	}
	defer conn.Close()
	if _, ok := conn.(*net.UnixConn); !ok {
		return syscall.EINVAL
	}
	c, e := filepipe.Connect(conn, l.Ticket)
	if e != nil {
		return e
	}
	root, e := adapter.NewRoot(context.Background(), c, int(l.Frame), int(l.IDBytes), l.Writable == 1)
	if e != nil {
		return e
	}
	server, e := fuse.NewServer(fs.NewNodeFS(root, options), "/dev/fd/3", &options.MountOptions)
	if e != nil {
		return e
	}
	// NewServer has processed FUSE_INIT and the private socket has already
	// authenticated and read the bound root. Only now notify the launcher.
	if _, e = ready.Write(l.Ticket[:]); e != nil {
		return e
	}
	ready.Close()
	server.Serve()
	return nil
}
