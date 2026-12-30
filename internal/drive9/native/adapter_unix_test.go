//go:build linux || darwin

package native

import (
	"context"
	"net"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
)

func TestAdapterChild(t *testing.T) {
	if len(os.Args) < 3 || os.Args[len(os.Args)-2] != "--adapter-test" {
		return
	}
	mode := os.Args[len(os.Args)-1]
	if os.Getenv("PARENT_SENTINEL") != "" {
		os.Exit(10)
	}
	device := os.NewFile(3, "device")
	if _, e := device.Stat(); e != nil {
		os.Exit(11)
	}
	socket := os.NewFile(4, "socket")
	cfg := os.NewFile(5, "config")
	ack := os.NewFile(6, "ready")
	launch, e := adapter.ReadLaunch(cfg)
	if e != nil {
		os.Exit(12)
	}
	cfg.Close()
	if mode == "exit" {
		os.Exit(0)
	}
	conn, e := net.FileConn(socket)
	if e != nil {
		os.Exit(13)
	}
	socket.Close()
	client, e := filepipe.Connect(conn, launch.Ticket)
	if e != nil {
		os.Exit(14)
	}
	if _, e = adapter.NewRoot(t.Context(), client, int(launch.Frame), int(launch.IDBytes), false); e != nil {
		os.Exit(15)
	}
	if mode == "wrong" {
		launch.Ticket[0]++
	}
	if _, e = ack.Write(launch.Ticket[:]); e != nil {
		os.Exit(16)
	}
	ack.Close()
	if mode == "disconnect" {
		conn.Close()
	}
	time.Sleep(30 * time.Second)
	os.Exit(17)
}

type rootFiles struct{ calls atomic.Int32 }

func (r *rootFiles) Call(ctx context.Context, q *pb.FsRequest) (*pb.FsResponse, error) {
	r.calls.Add(1)
	if q.GetStat() == nil || q.GetStat().RelPath != "" {
		return nil, filepipe.ErrPipe
	}
	return &pb.FsResponse{Attr: &pb.FileAttr{LocalNodeId: "root", Kind: pb.NodeKind_NODE_KIND_DIR}}, nil
}

func TestAdapterProcess(t *testing.T) {
	t.Setenv("PARENT_SENTINEL", "present")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"ok", "exit", "wrong", "ticket", "disconnect", "exec", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			files := new(rootFiles)
			ep, ticket, err := filepipe.New(files)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "ticket" {
				ticket[0]++
			}
			launch := adapter.Launch{Ticket: ticket, Frame: 4096, IDBytes: 100, UID: 1000, GID: 1000}
			dev, err := os.Open(os.DevNull)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "cancel" {
				cancel()
			}
			p, err := startAdapter(ctx, dev, ep, launch, func(run context.Context) *exec.Cmd {
				if mode == "exec" {
					return exec.CommandContext(run, "/nonexistent/ags-fuse")
				}
				return exec.CommandContext(run, exe, "-test.run=^TestAdapterChild$", "--", "--adapter-test", mode)
			})
			if _, e := dev.Stat(); e == nil {
				t.Fatal("device retained")
			}
			if ctx.Err() != nil && mode != "cancel" {
				t.Fatal("waited for deadline")
			}
			if mode != "ok" && mode != "disconnect" {
				if p != nil || err == nil {
					t.Fatal("unexpected readiness")
				}
				return
			}
			if files.calls.Load() != 1 {
				t.Fatal("missing root check")
			}
			if mode == "disconnect" && err != nil {
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if mode == "ok" {
				p.Stop()
				p.Stop()
			}
			select {
			case <-p.Done():
				select {
				case <-p.Lost():
				default:
					t.Fatal("missing channel termination")
				}
				if p.Wait() == nil {
					t.Fatal("unexpected success")
				}
			case <-ctx.Done():
				t.Fatal("not reaped")
			}
		})
	}
}
