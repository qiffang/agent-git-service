package native

import (
	"net"
	"os"
	"os/exec"

	"golang.org/x/sys/unix"
)

func namespaceID(name string) (uint64, error) {
	var st unix.Stat_t
	if err := unix.Stat("/proc/self/ns/"+name, &st); err != nil {
		return 0, err
	}
	return st.Ino, nil
}

// RunInit must be called only as the entry point of the dedicated child.
// The caller exits immediately on return, including all partial failures.
func RunInit() error {
	if os.Getpid() != 1 {
		return unix.EPERM
	}
	if err := unix.CloseRange(3, ^uint(0), unix.CLOSE_RANGE_CLOEXEC); err != nil {
		return err
	}
	device := os.NewFile(3, "fuse")
	config := os.NewFile(4, "init")
	ready := os.NewFile(5, "ready")
	start := os.NewFile(6, "start")
	result := os.NewFile(7, "result")
	finish := os.NewFile(8, "finish")
	if result == nil || finish == nil || device == nil || config == nil || ready == nil || start == nil {
		return unix.EBADF
	}
	r, req, digest, err := decodeInit(config)
	if err != nil {
		return err
	}
	if err = config.Close(); err != nil {
		return err
	}
	for name, parent := range map[string]uint64{"pid": r.ParentPID, "ipc": r.ParentIPC, "net": r.ParentNet} {
		id, e := namespaceID(name)
		if e != nil {
			return e
		}
		if id == 0 || id == parent {
			return unix.EPERM
		}
	}
	var readyRecord []byte
	if r.Disk {
		if err = r.Mount.enterDisk(device, r.DiskFileLimit); err != nil {
			return err
		}
		readyRecord = digest[:]
	} else {
		if err = r.Mount.prepare(device); err != nil {
			return err
		}
		if err = device.Close(); err != nil {
			return err
		}
		info, err := os.Open("/proc/self/mountinfo")
		if err != nil {
			return err
		}
		id, err := connectionID(info, gitRoot+"/repo.git")
		if e := info.Close(); e != nil {
			return e
		}
		if err != nil {
			return err
		}
		if err = r.Mount.enterRuntime(); err != nil {
			return err
		}
		readyRecord = mountReady(digest, id)
	}
	if _, err = ready.Write(readyRecord); err != nil {
		return err
	}
	if err = ready.Close(); err != nil {
		return err
	}
	if err = checkAck(start, digest); err != nil {
		return err
	}
	if err = start.Close(); err != nil {
		return err
	}
	cmd := exec.Command("/usr/bin/git", "http-backend")
	cmd.Dir = "/"
	cmd.Env = req.Environment()
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	if r.Method == receivePack {
		f := os.NewFile(9, "publication")
		if f == nil {
			return unix.EBADF
		}
		conn, e := net.FileConn(f)
		f.Close()
		if e != nil {
			return e
		}
		defer conn.Close()
		if _, ok := conn.(*net.UnixConn); !ok {
			return unix.EINVAL
		}
		l, e := net.Listen("unix", "/run/ags/publish.sock")
		if e != nil {
			return e
		}
		err = runWithHook(l, conn, cmd.Run)
	} else {
		err = cmd.Run()
	}
	if err != nil {
		return err
	}
	if err = sendRecord(result, digest[:]); err != nil {
		return err
	}
	if err = checkAck(finish, digest); err != nil {
		return err
	}
	return finish.Close()
}
