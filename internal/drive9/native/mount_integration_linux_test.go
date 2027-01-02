//go:build drive9_fuse

package native

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"github.com/ngaut/agent-git-service/internal/drive9/repofs"
	"golang.org/x/sys/unix"
)

type kernelFiles struct {
	onHead   func() error
	roots    atomic.Int32
	created  atomic.Bool
	readHead atomic.Bool
	next     atomic.Uint64
}

func (f *kernelFiles) Call(_ context.Context, q *pb.FsRequest) (*pb.FsResponse, error) {
	const head = "ref: refs/heads/main\n"
	attr := &pb.FileAttr{LocalNodeId: "HEAD", Kind: pb.NodeKind_NODE_KIND_FILE, Mode: 0600, Nlink: 1, Size: int64(len(head))}
	id := "write"
	switch {
	case q.GetReadDir() != nil && (q.GetReadDir().RelPath == "refs" || q.GetReadDir().RelPath == "objects"):
		return &pb.FsResponse{}, nil
	case q.GetStat() != nil && (q.GetStat().HandleId != 0 || q.GetStat().RelPath == "HEAD"):
		return &pb.FsResponse{Attr: attr}, nil
	case q.GetOpen() != nil && q.GetOpen().RelPath == "HEAD" && q.GetOpen().Flags == pb.OpenFlags_OPEN_RDONLY:
		return &pb.FsResponse{Attr: attr, HandleId: f.next.Add(1)}, nil
	case q.GetReadAt() != nil && q.GetReadAt().HandleId != 0:
		r := q.GetReadAt()
		if r.Offset < 0 {
			return nil, filepipe.ErrPipe
		}
		start := min(r.Offset, int64(len(head)))
		end := min(start+int64(r.Length), int64(len(head)))
		if start == 0 && end > 0 {
			if f.onHead != nil {
				if err := f.onHead(); err != nil {
					return nil, err
				}
			}
			f.readHead.Store(true)
		}
		return &pb.FsResponse{Data: []byte(head[start:end]), Eof: end == int64(len(head))}, nil
	case q.GetClose() != nil || q.GetFlush() != nil:
		return &pb.FsResponse{}, nil
	case q.GetStat() != nil && (q.GetStat().RelPath == "objects" || q.GetStat().RelPath == "refs"):
		id = q.GetStat().RelPath
	case q.GetStat() != nil && q.GetStat().RelPath == "":
		f.roots.Add(1)
		id = "root"
	case q.GetStat() != nil && q.GetStat().RelPath == "write":
		if !f.created.Load() {
			return &pb.FsResponse{Errno: int32(unix.ENOENT)}, nil
		}
	case q.GetStat() != nil:
		return &pb.FsResponse{Errno: int32(unix.ENOENT)}, nil
	case q.GetMkdir() != nil && q.GetMkdir().RelPath == "write":
		if !f.created.CompareAndSwap(false, true) {
			return nil, filepipe.ErrPipe
		}
	default:
		return nil, filepipe.ErrPipe
	}
	return &pb.FsResponse{Attr: &pb.FileAttr{LocalNodeId: id, Mode: 0700, Nlink: 2, Kind: pb.NodeKind_NODE_KIND_DIR}}, nil
}

// Run only in a disposable Linux test image with the trusted binary and
// empty root-owned runtime directories installed. The host sees no mount.
func TestPrivateKernelMount(t *testing.T) {
	for _, rw := range []uint8{0, 1} {
		t.Run([]string{"read", "write"}[rw], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var parent unix.Stat_t
			if err := unix.Stat("/proc/self/ns/mnt", &parent); err != nil {
				t.Fatal(err)
			}
			device, err := os.OpenFile("/dev/fuse", os.O_RDWR|unix.O_NOFOLLOW, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer device.Close()
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(ctx, exe, "-test.run=^TestMountInitFixture$", "--", "mount-fixture")
			cmd.Env = []string{}
			cmd.Dir = "/"
			cmd.ExtraFiles = []*os.File{device}
			cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: unix.CLONE_NEWNS | unix.CLONE_NEWPID | unix.CLONE_NEWNET | unix.CLONE_NEWIPC}
			input, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			defer input.Close()
			output, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			defer output.Close()
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if cmd.ProcessState == nil {
					cancel()
					_ = cmd.Wait()
				}
			}()
			spec := mountSpec{ParentMountNS: parent.Ino, UID: 1000, GID: 1000, Writable: rw, TmpBytes: 8 << 20}
			if err := binary.Write(input, binary.BigEndian, spec); err != nil {
				t.Fatal(err)
			}
			var ready [1]byte
			if _, err := io.ReadFull(output, ready[:]); err != nil || ready[0] != 1 {
				t.Fatal("init failed", err)
			}
			assertMounts(t, false, rw)
			files := new(kernelFiles)
			ep, ticket, err := filepipe.New(files)
			if err != nil {
				t.Fatal(err)
			}
			l := adapter.Launch{UID: spec.UID, GID: spec.GID, Frame: 4096, IDBytes: 4096, Writable: rw, Ticket: ticket}
			p, err := testAdapter(ctx, device, ep, l, adapterCommand(l, 128))
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				cancel()
				p.Stop()
				select {
				case <-p.Done():
				case <-time.After(5 * time.Second):
					t.Error("adapter did not drain")
				}
			}()
			if _, err := input.Write([]byte{1}); err != nil {
				t.Fatal(err)
			}
			if err := cmd.Wait(); err != nil {
				t.Fatal("stat fixture failed", err)
			}
			if files.created.Load() != (rw == 1) {
				t.Fatal("unexpected mkdir forwarding")
			}
			if !files.readHead.Load() {
				t.Fatal("Git did not read HEAD")
			}
			if files.roots.Load() < 2 {
				t.Fatal("missing kernel stat")
			}
			p.Stop()
			select {
			case <-p.Done():
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			assertMounts(t, false, rw)
		})
	}
}

func assertMounts(t *testing.T, inside bool, rw uint8) {
	t.Helper()
	f, e := os.Open("/proc/self/mountinfo")
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	scan := bufio.NewScanner(f)
	want := map[string][]string{
		gitRoot + "/dev/urandom": {"nosuid", "noexec"},
		gitRoot + "/dev/null":    {"nosuid", "noexec"},
		gitRoot:                  {"ro", "nosuid", "nodev"},
		gitRoot + "/tmp":         {"rw", "nosuid", "nodev", "noexec"},
		gitRoot + "/repo.git":    {[]string{"ro", "rw"}[rw], "nosuid", "nodev", "noexec"},
	}
	if rw == 1 {
		want[gitRoot+"/run/ags"] = []string{"rw", "nosuid", "nodev", "noexec"}
	}
	seen := map[string]bool{}
	for scan.Scan() {
		fields := strings.Fields(scan.Text())
		if len(fields) < 10 {
			t.Fatal("invalid mountinfo")
		}
		target := fields[4]
		if rw == 0 && target == gitRoot+"/run/ags" {
			t.Fatal("unexpected hook mount")
		}
		flags, ok := want[target]
		if !ok {
			continue
		}
		if !inside || seen[target] {
			t.Fatal("unexpected mount", target)
		}
		seen[target] = true
		options := "," + fields[5] + ","
		for _, flag := range flags {
			if !strings.Contains(options, ","+flag+",") {
				t.Fatal(target, "missing", flag)
			}
		}
		if (target == gitRoot+"/tmp" || target == gitRoot+"/run/ags") && !strings.Contains(scan.Text(), " - tmpfs ") {
			t.Fatal("expected tmpfs")
		}
		if target == gitRoot+"/repo.git" && (!strings.Contains(scan.Text(), " - fuse ") || strings.Contains(scan.Text(), "allow_other")) {
			t.Fatal("unexpected repository mount")
		}
	}
	if scan.Err() != nil || inside && len(seen) != len(want) {
		t.Fatal("mount visibility", seen, scan.Err())
	}
}

func TestMountInitFixture(t *testing.T) {
	if os.Args[len(os.Args)-1] != "mount-fixture" {
		t.Skip("child only")
	}
	var s mountSpec
	if err := binary.Read(os.Stdin, binary.BigEndian, &s); err != nil {
		t.Fatal(err)
	}
	device := os.NewFile(3, "fuse")
	if err := s.prepare(device); err != nil {
		t.Fatal(err)
	}
	if err := device.Close(); err != nil {
		t.Fatal(err)
	}
	assertMounts(t, true, s.Writable)
	if _, err := os.Stdout.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	var start [1]byte
	if _, err := io.ReadFull(os.Stdin, start[:]); err != nil || start[0] != 1 {
		t.Fatal("start", err)
	}
	if err := s.enterRuntime(); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir("/dev")
	if err != nil || len(entries) != 2 || entries[0].Name() != "null" || entries[1].Name() != "urandom" {
		t.Fatal("unexpected devices", entries, err)
	}
	var st unix.Stat_t
	if unix.Lstat("/dev/null", &st) != nil || requireDevice(st, 3) != nil {
		t.Fatal("invalid null")
	}
	if unix.Lstat("/dev/urandom", &st) != nil || requireDevice(st, 9) != nil {
		t.Fatal("invalid urandom")
	}
	for _, p := range []string{"/proc", "/dev/fuse", gitRoot} {
		if _, err := os.Lstat(p); !errors.Is(err, unix.ENOENT) {
			t.Fatal("unexpected runtime path", p, err)
		}
	}
	if err := os.Mkdir("/outside", 0700); err == nil {
		t.Fatal("runtime writable")
	}
	if err := os.Mkdir("/tmp/private", 0700); err != nil {
		t.Fatal("private scratch", err)
	}
	info, err := os.Stat("/repo.git")
	if err != nil || !info.IsDir() {
		t.Fatal("root stat", err)
	}
	cmd := exec.Command("/usr/bin/git", "--git-dir=/repo.git", "symbolic-ref", "HEAD")
	cmd.Env = []string{"PATH=/usr/bin:/bin", "HOME=/tmp", "LC_ALL=C", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_TERMINAL_PROMPT=0"}
	cmd.Dir = "/"
	cmd.Stdin = strings.NewReader("")
	cmd.Stderr = io.Discard
	out, err := cmd.Output()
	if err != nil || string(out) != "refs/heads/main\n" {
		t.Fatal("Git HEAD lookup failed", err)
	}
	err = os.Mkdir("/repo.git/write", 0700)
	if s.Writable == 0 && !errors.Is(err, unix.EROFS) || s.Writable == 1 && err != nil {
		t.Fatal("mkdir", err)
	}
}

// This test goes through the production init and adapter rather than
// TestMountInitFixture. The minimal bare repository remains simulated.
func TestPrivateHTTP(t *testing.T) {
	t.Run("direct", func(t *testing.T) { testPrivateHTTP(t, "") })
	t.Run("supervised", func(t *testing.T) {
		testPrivateHTTP(t, testCgroupParent(t))
	})
}

func testPrivateHTTP(t *testing.T, path string) {
	const lsRefs = "0014command=ls-refs\n00010000"
	u, del := deleteRequest()
	push, pack := packRequest(t)
	for _, tc := range []struct {
		name               string
		req                CGI
		body, kind, packet string
	}{
		{"push-pack", CGI{Receive: true, Length: int64(len(pack))}, pack, "git-receive-pack-result", "ok " + push.Ref + "\n"},
		{"allow-delete", CGI{Receive: true, Length: int64(len(del))}, del, "git-receive-pack-result", "ok " + u.Ref + "\n"},
		{"deny-delete", CGI{Receive: true, Length: int64(len(del))}, del, "git-receive-pack-result", "ng " + u.Ref + " denied\n"},
		{"fetch-discovery", CGI{Discovery: true}, "", "git-upload-pack-advertisement", "# service=git-upload-pack"},
		{"push-discovery", CGI{Discovery: true, Receive: true}, "", "git-receive-pack-advertisement", "# service=git-receive-pack"},
		{"ls-refs", CGI{Protocol: "version=2", Length: int64(len(lsRefs))}, lsRefs, "git-upload-pack-result", "0000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			files := new(kernelFiles)
			update := u
			var backend repofs.Channel = files
			if tc.name == "push-pack" {
				update = push
				storage := newPackFiles(t, files)
				backend = storage
				defer func() {
					if _, e := storage.root.Stat("objects/" + push.New[:2] + "/" + push.New[2:]); e != nil {
						t.Error(e)
					}
				}()
			}
			ep, ticket, err := filepipe.New(backend)
			if err != nil {
				t.Fatal(err)
			}
			launch := adapter.Launch{UID: 1000, GID: 1000, Ticket: ticket, Frame: 4096, IDBytes: 4096}
			input, w, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer input.Close()
			defer w.Close()
			if _, err = w.WriteString(tc.body); err != nil {
				t.Fatal(err)
			}
			w.Close()
			r, output, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			defer output.Close()
			done := make(chan error, 1)
			var gate *receive.Gate
			calls := 0
			if tc.req.Receive && !tc.req.Discovery {
				launch.Writable = 1
				gate, err = receive.New(receive.Intent{Updates: []receive.Update{update}, ReportV2: true}, func(context.Context, receive.Intent) (map[string]bool, error) {
					calls++
					return map[string]bool{update.Ref: tc.name != "deny-delete"}, nil
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			go func() {
				defer output.Close()
				defer input.Close()
				limits := LaunchLimits{TmpBytes: 8 << 20, FileDescriptors: 128}
				if path != "" {
					done <- supervisedHTTP(ctx, path, tc.name == "ls-refs", files, tc.req, ep, launch, limits, input, output, gate)
					return
				}
				done <- runHTTP("", (*exec.Cmd).Start, nil, ctx, tc.req, ep, launch, limits, input, output, gate)
			}()
			stop := context.AfterFunc(ctx, func() { r.Close() })
			defer stop()
			raw, err := io.ReadAll(io.LimitReader(r, 65537))
			if err != nil || len(raw) > 65536 {
				cancel()
			}
			runErr := <-done
			if runErr != nil || err != nil || len(raw) > 65536 {
				t.Fatal("Git HTTP", runErr, err, len(raw))
			}
			head, body, ok := bytes.Cut(raw, []byte("\r\n\r\n"))
			if !ok || !bytes.Contains(head, []byte("Content-Type: application/x-"+tc.kind)) || !bytes.Contains(body, []byte(tc.packet)) || !bytes.HasSuffix(body, []byte("0000")) {
				t.Fatal("invalid Git HTTP response")
			}
			if gate != nil {
				verified, e := gate.Report(bytes.NewReader(body))
				if e != nil || calls != 1 || !bytes.Contains(verified, []byte(tc.packet)) {
					t.Fatal("unverified publication", calls, e)
				}
			} else if !tc.req.Discovery && string(body) != "0000" {
				t.Fatal("unexpected empty repository refs")
			}
			if !files.readHead.Load() || files.created.Load() {
				t.Fatal("unexpected repository operations")
			}
			assertMounts(t, false, launch.Writable)
		})
	}
}
