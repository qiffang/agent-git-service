//go:build linux

// Command ags-drive9 serves the private Smart HTTP gateway on Linux.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/metadb"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
)

// The supervisor allocates and verifies all request resources.
type baseGroup struct{}

func (*baseGroup) Start(context.Context) error { return nil }
func (*baseGroup) StopProcesses() error        { return nil }
func (*baseGroup) StopFilesystem() error       { return nil }
func (*baseGroup) ClosePipes() error           { return nil }
func (*baseGroup) Verify() error               { return nil }

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx)
	cancel()
	if code != 0 {
		fmt.Fprintln(os.Stderr, "ags-drive9 startup, serving or shutdown failed")
	}
	os.Exit(code)
}

func logRuntimeFailure(stage string, err error) {
	where, reason := native.Diagnostic(err)
	if where != "" {
		stage = where
	}
	slog.Error("AGS runtime check failed", "stage", stage, "reason", reason)
}

// The scratch volume belongs to one AGS process and survives container restarts.
func cleanScratch(parent *os.File) error {
	names, err := parent.Readdirnames(-1)
	if err != nil {
		return err
	}
	dir := fmt.Sprintf("/proc/self/fd/%d", parent.Fd())
	for _, name := range names {
		if strings.HasPrefix(name, "ags-") {
			if err := os.RemoveAll(dir + "/" + name); err != nil {
				return err
			}
		}
	}
	return nil
}

func run(ctx context.Context) int {
	c, ok := environment()
	if !ok || len(os.Args) != 1 {
		return 1
	}
	store, err := metadb.Open(c.dsn)
	if err != nil {
		return 1
	}
	fd, err := unix.Open(c.parent, unix.O_DIRECTORY|unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		logRuntimeFailure("runtime.open", err)
		store.Close()
		return 1
	}
	parent := os.NewFile(uintptr(fd), c.parent)
	stage, check := "cgroup.parent", native.CheckCgroupParent
	if c.disk {
		stage, check = "disk.cleanup", cleanScratch
	}
	if err := check(parent); err != nil {
		logRuntimeFailure(stage, err)
		parent.Close()
		store.Close()
		return 1
	}
	pool, ep, err := endpoints(c, store, parent)
	if err != nil {
		parent.Close()
		store.Close()
		return 1
	}
	if err = preflight(ctx, c, parent, pool); err != nil {
		logRuntimeFailure("git.discovery", err)
		ep.Listener.Stop()
		ep.Backend.Close()
		shutdown, cancel := context.WithTimeout(context.Background(), 35*time.Second)
		defer cancel()
		if drained, _ := pool.Shutdown(shutdown); drained {
			parent.Close()
		}
		store.Close()
		return 1
	}
	lis, err := net.Listen("tcp", c.listen)
	if err != nil {
		ep.Listener.Stop()
		ep.Backend.Close()
		parent.Close()
		store.Close()
		return 1
	}
	worker := func(ctx context.Context) {
		store.RunPolicyWorker(ctx, c.poll, ep.Gateway, pb.NewDrive9GitBackendClient(ep.Backend))
	}
	return serve(ctx, lis, ep.Listener, pool, ep.Backend, store, parent, 35*time.Second, worker)
}

func endpoints(c config, store *metadb.Store, parent *os.File) (*native.Pool, *gateway.Endpoints, error) {
	newPool := native.NewPool
	if c.disk {
		newPool = native.NewDiskPool
	}
	pool, err := newPool(c.total, c.slot)
	if err != nil {
		return nil, nil, err
	}
	a, err := store.SmartAuthority()
	if err != nil {
		return nil, nil, err
	}
	ep, err := a.SmartEndpoints(gateway.TransportFromEnvironment(), c.token, c.backend, pool, parent, func() native.Group { return &baseGroup{} }, c.limits)
	return pool, ep, err
}

func serve(ctx context.Context, lis net.Listener, s *grpc.Server, pool *native.Pool, backend, store, parent io.Closer, grace time.Duration, worker func(context.Context)) int {
	workerCtx, stopWorker := context.WithCancel(ctx)
	exited := make(chan struct{})
	go func() { worker(workerCtx); close(exited) }()
	served := make(chan error, 1)
	go func() { served <- s.Serve(lis) }()
	var serveErr error
	select {
	case serveErr = <-served:
		served = nil
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	stopWorker()
	pool.Drain()
	stopped := make(chan struct{})
	go func() { s.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
		if served != nil {
			serveErr = <-served
		}
	case <-shutdown.Done():
		go s.Stop()
	}
	drained, err := pool.Shutdown(shutdown)
	if !drained {
		return 1
	}
	select {
	case <-exited:
	case <-shutdown.Done():
		return 1
	}
	closed := make(chan error, 1)
	go func() { closed <- errors.Join(backend.Close(), store.Close(), parent.Close()) }()
	select {
	case closeErr := <-closed:
		if shutdown.Err() == nil && serveErr == nil && err == nil && closeErr == nil {
			return 0
		}
	case <-shutdown.Done():
	}
	return 1
}
