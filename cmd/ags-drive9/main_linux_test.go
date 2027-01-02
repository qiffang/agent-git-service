//go:build linux

package main

import (
	"context"
	"errors"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngaut/agent-git-service/internal/drive9/native"
	"google.golang.org/grpc"
)

func TestEnvironment(t *testing.T) {
	for k, v := range map[string]string{"DRIVE9_AGS_LISTEN": "127.0.0.1:0", "DRIVE9_GIT_BACKEND_ADDRESS": "127.0.0.1:1", "DRIVE9_GIT_AGS_TOKEN": "fixture", "DRIVE9_AGS_METADB_DSN": "/fixture", "DRIVE9_AGS_CGROUP_DIR": t.TempDir()} {
		t.Setenv(k, v)
		t.Run(k, func(t *testing.T) {
			t.Setenv(k, "")
			if _, ok := environment(); ok {
				t.Fatal("missing value")
			}
		})
	}
	for _, name := range []string{"OUTBOX_POLL_MS", "MAX_SLOTS", "EXEC_UID", "EXEC_GID", "LIMIT_TMP_BYTES", "LIMIT_BODY_BYTES", "SLOT_MEMORY_BYTES", "SLOT_TMP_BYTES", "SLOT_PIDS", "SLOT_FDS"} {
		key := "DRIVE9_AGS_" + name
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	c, ok := environment()
	if !ok || c.poll != time.Second || c.limits.UID != 65534 || c.limits.GID != 65534 || c.limits.IDBytes != 4<<20 || c.limits.TmpBytes != 32<<20 || c.limits.BodyBytes != 64<<20 || c.total != (native.Resources{MemoryBytes: 2 << 30, TmpBytes: 256 << 20, Processes: 256, FileDescriptors: 1024}) {
		t.Fatal("bad defaults")
	}
	for k, v := range map[string]string{"OUTBOX_POLL_MS": "49", "MAX_SLOTS": "9", "EXEC_UID": "4294967297", "EXEC_GID": "4294967295", "LIMIT_TMP_BYTES": "67108864", "LIMIT_BODY_BYTES": "9223372036854775808", "SLOT_MEMORY_BYTES": "1", "SLOT_TMP_BYTES": "-1", "SLOT_PIDS": "0", "SLOT_FDS": "9"} {
		t.Run(k, func(t *testing.T) {
			for _, bad := range []string{"", "bad", v} {
				t.Setenv("DRIVE9_AGS_"+k, bad)
				if _, ok := environment(); ok {
					t.Fatal("accepted", bad)
				}
			}
		})
	}
	for value, want := range map[string]time.Duration{"50": 50 * time.Millisecond, "10000": 10 * time.Second, "10001": 0} {
		t.Setenv("DRIVE9_AGS_OUTBOX_POLL_MS", value)
		if c, ok := environment(); ok != (want != 0) || c.poll != want {
			t.Fatal(value)
		}
	}
	t.Setenv("DRIVE9_AGS_OUTBOX_POLL_MS", "1000")
	t.Setenv("DRIVE9_AGS_MAX_SLOTS", "8")
	t.Setenv("DRIVE9_AGS_EXEC_UID", "1001")
	if c, ok := environment(); !ok || c.total.Processes != 512 || c.limits.UID != 1001 {
		t.Fatal("overrides")
	}
}

type blockedGroup struct {
	baseGroup
	entered, release chan struct{}
	stopErr          error
}

func (g *blockedGroup) StopProcesses() error { return g.stopErr }
func (g *blockedGroup) Verify() error        { close(g.entered); <-g.release; return nil }

type closer func() error

func (f closer) Close() error { return f() }

type accepting struct {
	net.Listener
	ready chan struct{}
}

func (l accepting) Accept() (net.Conn, error) {
	select {
	case <-l.ready:
	default:
		close(l.ready)
	}
	return l.Listener.Accept()
}

func TestServe(t *testing.T) {
	for _, mode := range []string{"clean", "blocked worker", "failed stop", "blocked close", "timeout", "serve error", "drain"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			r := native.Resources{MemoryBytes: 1, Processes: 1, FileDescriptors: 1, TmpBytes: 1}
			p, err := native.NewPool(r, r)
			if err != nil {
				t.Fatal(err)
			}
			g := &blockedGroup{entered: make(chan struct{}), release: make(chan struct{})}
			if mode == "failed stop" {
				g.stopErr = errors.New("stop")
				close(g.release)
			}
			if mode == "timeout" || mode == "serve error" || mode == "drain" || mode == "failed stop" {
				err := p.Run(t.Context(), "tenant", g, func(context.Context) error { return nil })
				if !errors.Is(err, native.ErrResidual) {
					t.Fatal(err)
				}
				<-g.entered
			}
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer lis.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if mode == "serve error" {
				lis.Close()
			}
			var count atomic.Int32
			block := make(chan struct{})
			defer close(block)
			var exited atomic.Bool
			worker := func(ctx context.Context) {
				<-ctx.Done()
				if mode == "blocked worker" {
					<-block
				}
				exited.Store(true)
			}
			next := func(want int32) closer {
				return func() error {
					if !exited.Load() {
						t.Error("closed before worker exit")
					}
					if count.Add(1) != want {
						t.Error("close order")
					}
					if mode == "blocked close" && want == 2 {
						<-block
					}
					return nil
				}
			}
			grace := 2 * time.Second
			if mode == "timeout" || mode == "blocked close" || mode == "blocked worker" {
				grace = 150 * time.Millisecond
			}
			ready := make(chan struct{})
			result := make(chan int, 1)
			go func() {
				result <- serve(ctx, accepting{lis, ready}, grpc.NewServer(), p, next(1), next(2), next(3), grace, worker)
			}()
			if mode != "serve error" {
				<-ready
				cancel()
			}
			if mode == "serve error" || mode == "drain" {
				deadline := time.Now().Add(time.Second)
				for p.Ready() && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				if p.Ready() || count.Load() != 0 {
					t.Fatal("closed before verification")
				}
				close(g.release)
			}
			select {
			case code := <-result:
				switch mode {
				case "blocked worker":
					if code != 1 || count.Load() != 0 {
						t.Fatal(code, count.Load())
					}
				case "timeout":
					if code != 1 || count.Load() != 0 {
						t.Fatal(code, count.Load())
					}
					close(g.release)
				case "blocked close":
					if code != 1 || count.Load() != 2 {
						t.Fatal(code, count.Load())
					}
				default:
					want := 1
					if mode == "clean" || mode == "drain" {
						want = 0
					}
					if count.Load() != 3 || code != want {
						t.Fatal(code, count.Load())
					}
				}
			case <-time.After(3 * time.Second):
				t.Fatal("shutdown hung")
			}
		})
	}
}

func TestDiskEnvironment(t *testing.T) {
	for _, name := range []string{"LISTEN", "METADB_DSN"} {
		t.Setenv("DRIVE9_AGS_"+name, "fixture")
	}
	t.Setenv("DRIVE9_GIT_BACKEND_ADDRESS", "fixture")
	t.Setenv("DRIVE9_GIT_AGS_TOKEN", "fixture")
	t.Setenv("DRIVE9_AGS_CGROUP_DIR", "")
	for _, dir := range []string{"", "relative", "/", "/tmp/../scratch", "/scratch"} {
		t.Setenv("DRIVE9_AGS_SCRATCH_DIR", dir)
		c, ok := environment()
		if ok != (dir == "/scratch") || ok && (!c.disk || c.parent != dir) {
			t.Fatal(dir)
		}
	}
	t.Setenv("DRIVE9_AGS_CGROUP_DIR", "/sys/fs/cgroup")
	if _, ok := environment(); ok {
		t.Fatal("ambiguous runtime")
	}
}

func TestDiskCleanScratch(t *testing.T) {
	dir, other := t.TempDir(), t.TempDir()
	if err := os.MkdirAll(dir+"/ags-orphan/objects/pack", 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(other, dir+"/ags-link"); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{dir + "/keep", other + "/keep", dir + "/ags-orphan/objects/pack/test"} {
		if err := os.WriteFile(file, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		parent, err := os.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err = cleanScratch(parent); err != nil {
			t.Fatal(err)
		}
		parent.Close()
		if err = cleanScratch(parent); err == nil {
			t.Fatal("closed parent accepted")
		}
	}
	for _, root := range []string{dir, other} {
		entries, err := os.ReadDir(root)
		if err != nil || len(entries) != 1 || entries[0].Name() != "keep" {
			t.Fatal(entries, err)
		}
	}
}
