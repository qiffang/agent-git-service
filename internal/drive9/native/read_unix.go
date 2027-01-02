//go:build linux || darwin

package native

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"net"
	"os"
	"os/exec"
	"syscall"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

type httpJob struct {
	diskFileLimit     uint64
	install           func(context.Context) error
	watch             *connectionWatch
	startCmd          func(*exec.Cmd) error
	request           CGI
	gate              *receive.Gate
	mount             mountSpec
	pid, ipc, network uint64
	files             *filepipe.Endpoint
	launch            adapter.Launch
}

func (j httpJob) record() ([]byte, error) {
	if _, err := j.launch.Options(); err != nil {
		return nil, err
	}
	push := j.request.Receive && !j.request.Discovery
	if push != (j.gate != nil) || push != (j.launch.Writable == 1) || j.mount.Writable != j.launch.Writable {
		return nil, syscall.EINVAL
	}
	if j.files == nil || !j.request.Valid() || j.mount.TmpBytes == 0 || j.mount.TmpBytes > 1<<63-1 {
		return nil, syscall.EINVAL
	}
	r := initRecord{Disk: j.install != nil, DiskFileLimit: j.diskFileLimit, Version: 1, ParentPID: j.pid, ParentIPC: j.ipc, ParentNet: j.network, Mount: j.mount, Length: j.request.Length, ProtocolLength: uint16(len(j.request.Protocol))}
	r.Mount.UID, r.Mount.GID = j.launch.UID, j.launch.GID
	switch {
	case push:
		r.Version, r.Method = 2, receivePack
	case j.request.Receive:
		r.Method = advertiseReceive
	case j.request.Discovery:
		r.Method = advertiseUpload
	default:
		r.Method = uploadPack
	}
	rand.Read(r.Nonce[:])
	return r.encode(j.request.Protocol)
}

func sendRecord(w *os.File, data []byte) error {
	if _, err := w.Write(data); err != nil {
		return err
	}
	return w.Close()
}

// run owns device and both child stdio ends. The caller services the
// opposite ends concurrently. Never share these pipes between jobs.
func (j httpJob) run(ctx context.Context, device, in, out *os.File, initCmd, adapterCmd func(context.Context) *exec.Cmd) (err error) {
	for _, f := range []*os.File{device, in, out} {
		if f != nil {
			j.watch.track(f)
			defer f.Close()
		}
	}
	deadline, ok := ctx.Deadline()
	if j.startCmd == nil || !ok || device == nil || in == nil || out == nil || in == out || device == in || device == out {
		return syscall.EINVAL
	}
	data, err := j.record()
	if err != nil {
		return err
	}
	digest := sha256.Sum256(data)
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	var parent, child [5]*os.File
	for i := range parent {
		r, w, e := os.Pipe()
		if e != nil {
			return e
		}
		j.watch.track(r, w)
		defer r.Close()
		defer w.Close()
		if i%2 == 0 {
			parent[i], child[i] = w, r
		} else {
			parent[i], child[i] = r, w
		}
		if err = parent[i].SetDeadline(deadline); err != nil {
			return err
		}
	}
	config, ready, start, result, finish := parent[0], parent[1], parent[2], parent[3], parent[4]
	stop := context.AfterFunc(run, func() {
		for _, f := range parent {
			f.Close()
		}
	})
	defer stop()
	cmd := initCmd(run)
	cmd.Env = []string{}
	cmd.Dir = "/"
	cmd.Stdin, cmd.Stdout = in, out
	cmd.ExtraFiles = append([]*os.File{device}, child[:]...)
	var hook net.Conn
	var peer *os.File
	if j.gate != nil {
		hook, peer, err = privatePair(j.watch)
		if err != nil {
			return err
		}
		defer hook.Close()
		defer peer.Close()
		cmd.ExtraFiles = append(cmd.ExtraFiles, peer)
	}
	if err = j.startCmd(cmd); err != nil {
		return atStage("init.clone", err)
	}
	var p *AdapterProcess
	exit := make(chan error, 1)
	go func() { exit <- cmd.Wait(); cancel() }()
	defer func() {
		if err != nil {
			cancel()
		}
		err = errors.Join(err, <-exit, ctx.Err())
		if p != nil {
			p.Stop()
			<-p.Done()
		}
	}()
	var published chan error
	if j.gate != nil {
		peer.Close()
		published = make(chan error, 1)
		go func() {
			e := servePublicationWithInstall(run, hook, j.gate, j.install)
			if e != nil {
				cancel()
			}
			published <- e
		}()
		defer func() {
			if err != nil {
				cancel()
			}
			if published != nil {
				err = errors.Join(err, <-published)
			}
		}()
	}
	for _, f := range child {
		f.Close()
	}
	in.Close()
	out.Close()
	if j.watch != nil && j.install == nil {
		j.watch.pending = true
	}
	if err = sendRecord(config, data); err != nil {
		return err
	}
	if j.install != nil {
		if err = checkAck(ready, digest); err != nil {
			return atStage("disk.mount", err)
		}
	} else {
		id, err := readMountReady(ready, digest)
		if err != nil {
			return atStage("init.mount", err)
		}
		if j.watch != nil {
			if err = j.watch.observe(id); err != nil {
				return err
			}
		}
		p, err = launchAdapter(run, device, j.files, j.launch, adapterCmd, j.startCmd, j.watch)
		if err != nil {
			return atStage("fuse.launch", err)
		}

		// Loss before a verified Git result aborts the init and its descendants.
		// Afterwards release init explicitly so unmount cannot race the result.
		completed := make(chan struct{})
		watched := make(chan struct{})
		defer func() { close(completed); <-watched }()
		go func() {
			defer close(watched)
			select {
			case <-p.Lost():
				result.Close()
			case <-completed:
			}
		}()
	}
	if err = sendRecord(start, digest[:]); err != nil {
		return err
	}
	if err = checkAck(result, digest); err != nil {
		return err
	}
	if published != nil {
		err = <-published
		published = nil
		if err != nil {
			return err
		}
	}
	if p != nil {
		if err = j.files.WaitReleased(run, p.Lost()); err != nil {
			return err
		}
		select {
		case <-p.Lost():
			return filepipe.ErrPipe
		default:
		}
	}
	return sendRecord(finish, digest[:])
}
