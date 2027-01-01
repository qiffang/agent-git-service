package gateway

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"google.golang.org/grpc"
)

type creationPolicy struct{}

func (creationPolicy) ResolveRepository(_ context.Context, _ *pb.SessionStart, _ uint64, slot pb.RepoSlot) (*pb.BindRepoRequest, error) {
	return &pb.BindRepoRequest{Slot: slot, Space: "space", RepoId: "2", RepoName: "repo", Mode: pb.AccessMode_ACCESS_MODE_READ_WRITE, CreateIfMissing: true, DefaultBranch: "refs/heads/main"}, nil
}

func checkDiscoveryFiles(ctx context.Context, op *Operation) error {
	repo, _, err := op.bind(ctx, creationPolicy{}, pb.RepoSlot_REPO_SLOT_PRIMARY)
	if err != nil {
		return err
	}
	defer repo.Close()
	_, l, err := op.NativeFiles(ctx, 1000, 1000, 4096)
	if err != nil || l.Writable != 0 || repo.writable {
		return ErrProtocol
	}
	if _, err = repo.Call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Mkdir{Mkdir: &pb.FsMkdirOp{RelPath: "unexpected"}}}); !errors.Is(err, os.ErrPermission) {
		return ErrProtocol
	}
	if _, err = repo.Filesystem().Stat("HEAD"); err != nil {
		return err
	}
	if err = op.Respond(200, nil); err != nil {
		return err
	}
	return op.WriteBody([]byte("discovery"), true)
}

type peerBranchPolicy struct{ policy }

func (peerBranchPolicy) AuthorizeRefs(_ context.Context, _ *pb.SessionStart, _ uint64, _, _ string, updates []receive.Update) (map[receive.Update]RefDecision, error) {
	decisions := make(map[receive.Update]RefDecision, len(updates))
	for _, u := range updates {
		decisions[u] = RejectRef
		if u.Ref == "refs/heads/topic" {
			decisions[u] = RequireFastForward
		}
	}
	return decisions, nil
}

// Separate processes avoid registering two copies of ags.v1 in one Go binary.
func TestDrive9Peer(t *testing.T) {
	root := os.Getenv("DRIVE9_FS_CHECKOUT")
	if root == "" {
		t.Skip("set DRIVE9_FS_CHECKOUT to a trusted Drive9 checkout")
	}
	source, err := filepath.Abs("testdata/peer.go")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if out, e := exec.Command("git", "init", "--bare", filepath.Join(dir, "repo.git")).CombinedOutput(); e != nil {
		t.Fatal(e, string(out))
	}
	pack, oid, socket := peerPack(t, dir)
	a := new(auth)
	s, err := New("interop-test-only", a, func(ctx context.Context, op *Operation) error {
		if op.start.HttpRequest.Method == "GET" {
			return checkDiscoveryFiles(ctx, op)
		}
		if op.start.HttpRequest.Path == "/space/repo.git/git-upload-pack" {
			return checkPeerUpload(ctx, op, dir)
		}
		if strings.HasPrefix(op.start.OpId, "pack_") {
			return op.pushHTTP(ctx, peerBranchPolicy{policy{"repo"}}, testNativePool(), readGroup{}, ReadLimits{UID: 1000, GID: 1000, IDBytes: 4096, TmpBytes: 1 << 20, BodyBytes: 4096}, peerPush(dir, socket))
		}
		p, e := op.push(ctx, policy{"repo"}, nil)
		if e != nil {
			return e
		}
		defer p.Close()
		data, e := io.ReadAll(p.Body)
		if e != nil || len(data) != int(op.start.HttpRequest.ContentLength) {
			return ErrProtocol
		}
		if _, e = op.mux.bound[1].fs.Stat("HEAD"); e != nil {
			return e
		}
		if e = op.Respond(200, nil); e != nil {
			return e
		}
		return op.WriteBody([]byte("fixture"), true)
	})
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	pb.RegisterAGSGatewayServer(g, s)
	go g.Serve(l)
	defer g.Stop()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "run", "-mod=readonly", source, l.Addr().String(), pack, oid)
	cmd.Dir = root
	if b, e := cmd.CombinedOutput(); e != nil {
		t.Fatalf("%v: %s", e, b)
	}
	repo := filepath.Join(dir, "repo.git")
	if err := exec.CommandContext(ctx, "git", "-C", repo, "cat-file", "-e", oid+"^{commit}").Run(); err != nil {
		t.Fatal(err)
	}
	if b, e := exec.CommandContext(ctx, "git", "-C", repo, "for-each-ref").Output(); e != nil || len(b) != 0 {
		t.Fatal("Git changed refs outside publisher", e)
	}
	if a.admitted.Load() != 10 {
		t.Fatal("unexpected admission count")
	}
}

func TestFirstDiscoveryIsReadOnlyAfterBind(t *testing.T) {
	s, w, _, st := setup(t, checkDiscoveryFiles)
	st.HttpRequest = discovery().HttpRequest
	st.HttpRequest.Path = "/space/repo.git/info/refs"
	st.Principal = discovery().Principal
	st.Principal.Space = "space"
	st.Principal.ScopedRepoName = "repo"
	st.Limits.MaxFrameBytes = 4096
	done := run(s, w)
	w.bindReply(t, pb.RepoSlot_REPO_SLOT_PRIMARY)
	q := w.next(t).GetFsRequest()
	if q.GetStat().GetRelPath() != "HEAD" || q.MutSeq != 0 {
		t.Fatal("expected read-only HEAD request")
	}
	w.reply(&pb.FsResponse{ReqSeq: q.ReqSeq, Attr: &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_FILE, LocalNodeId: "file", Size: 21}})
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

type peerReadPolicy struct{}

func (peerReadPolicy) ResolveRepository(_ context.Context, _ *pb.SessionStart, _ uint64, slot pb.RepoSlot) (*pb.BindRepoRequest, error) {
	return &pb.BindRepoRequest{Slot: slot, Space: "space", RepoId: "2", RepoName: "repo", Mode: pb.AccessMode_ACCESS_MODE_READ_ONLY}, nil
}

// Use real Git but substitute a temporary empty bare repository for FUSE.
func checkPeerUpload(ctx context.Context, op *Operation, dir string) error {
	open := func(active context.Context) (io.Closer, error) {
		return op.Repository(active, peerReadPolicy{}, pb.RepoSlot_REPO_SLOT_PRIMARY)
	}
	return op.readHTTP(ctx, testNativePool(), readGroup{}, ReadLimits{UID: 1000, GID: 1000, IDBytes: 4096, TmpBytes: 1 << 20, BodyBytes: 4096}, open, func(c context.Context, q native.CGI, _ *filepipe.Endpoint, l adapter.Launch, _ native.LaunchLimits, in, out *os.File) error {
		if q.Protocol != "version=2" || q.Receive || q.Discovery || l.Writable != 0 {
			return ErrProtocol
		}
		cmd := exec.CommandContext(c, "git", "http-backend")
		cmd.Env = q.Environment()
		cmd.Env[slices.Index(cmd.Env, "GIT_PROJECT_ROOT=/")] = "GIT_PROJECT_ROOT=" + dir
		cmd.Stdin, cmd.Stdout = in, out
		return cmd.Run()
	})
}

func peerPack(t *testing.T, dir string) (string, string, string) {
	t.Helper()
	source := t.TempDir()
	git := func(stdin string, args ...string) []byte {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = source
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + source, "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1"}
		cmd.Stdin = strings.NewReader(stdin)
		data, e := cmd.Output()
		if e != nil {
			t.Fatal(e)
		}
		return data
	}
	git("", "init", "-q")
	git("", "-c", "user.name=fixture", "-c", "user.email=test@example.org", "commit", "--allow-empty", "-qm", "fixture")
	oid := strings.TrimSpace(string(git("", "rev-parse", "HEAD")))
	pack := filepath.Join(source, "input.pack")
	if e := os.WriteFile(pack, git(oid+"\n", "pack-objects", "--stdout", "--revs"), 0600); e != nil {
		t.Fatal(e)
	}
	socketDir, e := os.MkdirTemp("/tmp", "ags-peer-")
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { os.RemoveAll(socketDir) })
	socket := filepath.Join(socketDir, "hook")
	cmd := exec.CommandContext(t.Context(), "go", "build", "-ldflags", "-X main.socket="+socket, "-o", filepath.Join(dir, "hooks", "proc-receive"), "../../../cmd/ags-proc-receive")
	if b, e := cmd.CombinedOutput(); e != nil {
		t.Fatal(e, string(b))
	}
	return pack, oid, socket
}

// Use a temporary bare repository and connect the compiled hook directly
// to the gateway gate. The Linux init relay is exercised separately.
func peerPush(dir, socket string) pushRunner {
	return func(ctx context.Context, q native.CGI, _ *filepipe.Endpoint, l adapter.Launch, _ native.LaunchLimits, in, out *os.File, gate *receive.Gate) error {
		if !q.Receive || q.Discovery || l.Writable != 1 {
			return ErrProtocol
		}
		listener, e := net.Listen("unix", socket)
		if e != nil {
			return e
		}
		done := make(chan error, 1)
		go func() {
			conn, err := listener.Accept()
			if err == nil {
				stop := context.AfterFunc(ctx, func() { conn.Close() })
				if err = conn.SetDeadline(time.Now().Add(2 * time.Second)); err == nil {
					err = gate.Serve(ctx, conn, conn)
				}
				stop()
				conn.Close()
			}
			done <- err
		}()
		cmd := exec.CommandContext(ctx, "git", "http-backend")
		cmd.Env = q.Environment()
		cmd.Env[slices.Index(cmd.Env, "GIT_PROJECT_ROOT=/")] = "GIT_PROJECT_ROOT=" + dir
		cmd.Env[slices.Index(cmd.Env, "GIT_CONFIG_VALUE_0=/usr/libexec/ags-hooks")] = "GIT_CONFIG_VALUE_0=" + filepath.Join(dir, "hooks")
		cmd.Stdin, cmd.Stdout = in, out
		e = cmd.Run()
		listener.Close()
		return errors.Join(e, <-done)
	}
}
