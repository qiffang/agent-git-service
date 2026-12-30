package gateway

import (
	"context"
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
	if a.admitted.Load() != 1 {
		t.Fatal("unexpected admission count")
	}
}
