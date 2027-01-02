package native

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type group struct {
	stopped             atomic.Int32
	block               chan struct{}
	pipes               chan struct{}
	startErr, verifyErr error
}

func (g *group) Start(context.Context) error { return g.startErr }
func (g *group) StopProcesses() error {
	g.stopped.Add(1)
	if g.block != nil {
		<-g.block
	}
	return nil
}
func (g *group) StopFilesystem() error { g.stopped.Add(1); return nil }
func (g *group) ClosePipes() error {
	g.stopped.Add(1)
	if g.pipes != nil {
		close(g.pipes)
	}
	return nil
}
func (g *group) Verify() error {
	if g.stopped.Load() != 3 {
		return errors.New("incomplete cleanup")
	}
	return g.verifyErr
}
func success(context.Context) error { return nil }
func TestAdmission(t *testing.T) {
	p := testNativePool()
	p.queueLimit = 20 * time.Millisecond
	for _, k := range []string{"a", "a", "b", "b", "c", "c", "d", "d"} {
		if err := p.acquire(t.Context(), k); err != nil {
			t.Fatal(err)
		}
	}
	if p.acquire(t.Context(), "a") != ErrTenantBusy || p.acquire(t.Context(), "e") != ErrUnavailable {
		t.Fatal("capacity")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if p.acquire(ctx, "e") != context.Canceled {
		t.Fatal("canceled")
	}
	p.free("d", false)
	if err := p.Run(t.Context(), "e", &group{}, success); err != nil {
		t.Fatal(err)
	}
	if p.active != 7 || p.waiting != 0 || len(p.tenants) != 4 {
		t.Fatal("leaked capacity")
	}
}
func TestFailedStartAndResidual(t *testing.T) {
	p := testNativePool()
	g := &group{startErr: context.Canceled}
	if err := p.Run(t.Context(), "a", g, success); !errors.Is(err, g.startErr) || g.stopped.Load() != 3 || p.active != 0 {
		t.Fatal(err)
	}
	for range 2 {
		if err := p.Run(t.Context(), "a", &group{verifyErr: errors.New("still mounted")}, success); !errors.Is(err, ErrResidual) {
			t.Fatal(err)
		}
	}
	if p.Ready() || p.active != 2 || p.acquire(t.Context(), "b") != ErrUnavailable {
		t.Fatal("residual reused")
	}
}
func TestBlockedCleanup(t *testing.T) {
	p := testNativePool()
	p.cleanupLimit = 50 * time.Millisecond
	g := &group{block: make(chan struct{}), pipes: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := p.Run(ctx, "a", g, func(context.Context) error { cancel(); <-g.pipes; return nil })
	if !errors.Is(err, context.Canceled) || !errors.Is(err, ErrResidual) {
		t.Fatal(err)
	}
	p.mu.Lock()
	changed := p.changed
	held := p.active == 1 && p.residual == 1
	p.mu.Unlock()
	close(g.block)
	if !held {
		t.Fatal("released early")
	}
	select {
	case <-changed:
	case <-time.After(time.Second):
		t.Fatal("cleanup stalled")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.active != 0 || p.residual != 0 {
		t.Fatal("lost cleanup")
	}
}

func TestCapacityErrorAfterAdmission(t *testing.T) {
	for _, cause := range []error{ErrTenantBusy, ErrUnavailable} {
		for _, stage := range []string{"start", "operation", "cleanup"} {
			g := new(group)
			if stage == "start" {
				g.startErr = cause
			}
			if stage == "cleanup" {
				g.verifyErr = cause
			}
			called := false
			err := testNativePool().Run(t.Context(), "t", g, func(context.Context) error {
				called = true
				if stage == "operation" {
					return cause
				}
				return nil
			})
			if err == cause || !errors.Is(err, cause) || errors.Is(err, ErrResidual) != (stage == "cleanup") || called != (stage != "start") {
				t.Fatal(stage, err, called)
			}
		}
	}
}

func testNativePool() *Pool {
	total := Resources{MemoryBytes: 8 << 30, Processes: 256, FileDescriptors: 1024, TmpBytes: 8 << 20}
	slot := Resources{MemoryBytes: 1 << 30, Processes: 32, FileDescriptors: 128, TmpBytes: 1 << 20}
	p, err := NewPool(total, slot)
	if err != nil {
		panic(err)
	}
	return p
}

func TestPoolBudget(t *testing.T) {
	total := Resources{19, 19, 19, 19}
	for _, slot := range []Resources{{5, 1, 1, 1}, {1, 5, 1, 1}, {1, 1, 5, 1}, {1, 1, 1, 5}} {
		p, err := NewPool(total, slot)
		if err != nil || p.capacity != 3 {
			t.Fatalf("reservation %+v: %v, pool %+v", slot, err, p)
		}
	}
	for _, slot := range []Resources{{0, 1, 1, 1}, {1, 0, 1, 1}, {1, 1, 0, 1}, {1, 1, 1, 0}, {1, 1, 1, 20}} {
		if p, err := NewPool(total, slot); err != ErrUnavailable || p != nil {
			t.Fatalf("accepted %+v", slot)
		}
	}
	max := ^uint64(0)
	p, err := NewPool(Resources{max, max, max, max}, Resources{1, 1, 1, 1})
	if err != nil || p.capacity != 8 {
		t.Fatal("pod ceiling", err)
	}
	var empty Pool
	if empty.Ready() || empty.acquire(t.Context(), "a") != ErrUnavailable {
		t.Fatal("unconfigured pool")
	}
}

func TestResidualKeepsBudget(t *testing.T) {
	slot := Resources{10, 2, 16, 2}
	p, err := NewPool(slot, slot)
	if err != nil {
		t.Fatal(err)
	}
	p.queueLimit = 20 * time.Millisecond
	if err := p.Run(t.Context(), "a", &group{}, success); err != nil {
		t.Fatal(err)
	}
	if err := p.Run(t.Context(), "b", &group{verifyErr: errors.New("unconfirmed")}, success); !errors.Is(err, ErrResidual) {
		t.Fatal(err)
	}
	g := &group{}
	if err := p.Run(t.Context(), "c", g, success); err != ErrUnavailable || g.stopped.Load() != 0 || !p.Ready() {
		t.Fatal("residual budget reused", err)
	}
}

type shutdownGroup struct {
	group
	verifying, unblock chan struct{}
	stopErr            error
}

func (g *shutdownGroup) StopProcesses() error { g.group.StopProcesses(); return g.stopErr }
func (g *shutdownGroup) Verify() error {
	close(g.verifying)
	<-g.unblock
	return g.group.Verify()
}

func TestShutdown(t *testing.T) {
	for _, mode := range []string{"clean", "stop", "verify", "expired quarantine"} {
		t.Run(mode, func(t *testing.T) {
			p := testNativePool()
			g := &shutdownGroup{verifying: make(chan struct{}), unblock: make(chan struct{})}
			switch mode {
			case "stop":
				g.stopErr = errors.New("stop")
			case "verify":
				g.verifyErr = errors.New("verify")
			case "expired quarantine":
				p.cleanupLimit = time.Millisecond
				p.residualLimit = 2 * time.Millisecond
			}
			done := make(chan error, 1)
			go func() { done <- p.Run(t.Context(), "tenant", g, success) }()
			<-g.verifying
			if mode == "expired quarantine" {
				if !errors.Is(<-done, ErrResidual) {
					t.Fatal("missing timeout")
				}
				deadline := time.Now().Add(time.Second)
				for p.Ready() && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				if p.Ready() {
					t.Fatal("quarantine still live")
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if ok, err := p.Shutdown(ctx); ok || !errors.Is(err, ErrResidual) || !errors.Is(err, context.Canceled) {
				t.Fatal(ok, err)
			}
			if p.Ready() || p.acquire(t.Context(), "other") != ErrUnavailable {
				t.Fatal("admission after drain")
			}
			close(g.unblock)
			ok, err := p.Shutdown(t.Context())
			if !ok || (mode == "clean" && err != nil) || (mode != "clean" && err != ErrResidual) {
				t.Fatal(ok, err)
			}
			if mode != "expired quarantine" {
				if err := <-done; (mode == "clean") != (err == nil) {
					t.Fatal(err)
				}
			}
		})
	}
}

// Pause between publishing a failed stop and registering quarantine.
func TestShutdownBeforeQuarantine(t *testing.T) {
	p := testNativePool()
	if err := p.acquire(t.Context(), "a"); err != nil {
		t.Fatal(err)
	}
	p.finishCleanup(errors.New("stop failed"))
	if ok, err := p.Shutdown(t.Context()); !ok || err != ErrResidual {
		t.Fatal(ok, err)
	}
}

func TestDiskAdmission(t *testing.T) {
	slot := Resources{1, 1, 1, 1}
	p, err := NewDiskPool(Resources{8, 8, 8, 8}, slot)
	if err != nil || p.queueLimit != 30*time.Second {
		t.Fatal(err)
	}
	for range 4 {
		if err = p.acquire(t.Context(), "a"); err != nil {
			t.Fatal(err)
		}
	}
	if err = p.acquire(t.Context(), "b"); err != nil {
		t.Fatal(err)
	}
	p.queueLimit = 10 * time.Millisecond
	if err = p.acquire(t.Context(), "a"); err != ErrUnavailable || p.waiting != 0 {
		t.Fatal(err)
	}
	p.queueLimit = time.Second
	for _, abort := range []bool{true, false} {
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() { result <- p.acquire(ctx, "a") }()
		deadline := time.Now().Add(time.Second)
		for {
			p.mu.Lock()
			queued := p.queuedByTenant["a"] == 1
			p.mu.Unlock()
			if queued {
				break
			}
			if time.Now().After(deadline) {
				cancel()
				t.Fatal("not queued")
			}
			time.Sleep(time.Millisecond)
		}
		var want error
		if abort {
			cancel()
			want = context.Canceled
		} else {
			p.free("a", false)
		}
		err = <-result
		cancel()
		if err != want || p.waiting != 0 || p.tenants["a"] != 4 {
			t.Fatal(err)
		}
	}
}

func TestDiskTenantQueue(t *testing.T) {
	p, err := NewDiskPool(Resources{8, 8, 8, 8}, Resources{1, 1, 1, 1})
	if err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if err := p.acquire(t.Context(), "a"); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	results := make(chan error, 16)
	for range 16 {
		go func() { results <- p.acquire(ctx, "a") }()
	}
	for {
		p.mu.Lock()
		full := p.queuedByTenant["a"] == 16
		p.mu.Unlock()
		if full {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("queue did not fill")
		}
		time.Sleep(time.Millisecond)
	}
	if err := p.acquire(ctx, "a"); err != ErrTenantBusy {
		t.Fatal(err)
	}
	if err := p.acquire(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	cancel()
	for range 16 {
		if err := <-results; err != context.Canceled {
			t.Fatal(err)
		}
	}
	if p.waiting != 0 || len(p.queuedByTenant) != 0 {
		t.Fatal("queue leaked")
	}
}
