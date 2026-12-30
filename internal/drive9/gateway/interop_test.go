package gateway

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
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
	a := new(auth)
	s, err := New("interop-test-only", a, func(ctx context.Context, op *Operation) error {
		if op.start.HttpRequest.Method == "GET" {
			return checkDiscoveryFiles(ctx, op)
		}
		p, e := op.Push(ctx, policy{"repo"})
		if e != nil {
			return e
		}
		defer p.Close()
		data, e := io.ReadAll(p.Body)
		if e != nil || len(data) != int(op.start.HttpRequest.ContentLength) {
			return ErrProtocol
		}
		if _, e = p.Files.Stat("HEAD"); e != nil {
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
	cmd := exec.CommandContext(ctx, "go", "run", "-mod=readonly", source, l.Addr().String())
	cmd.Dir = root
	if b, e := cmd.CombinedOutput(); e != nil {
		t.Fatalf("%v: %s", e, b)
	}
	if a.admitted.Load() != 2 {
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
