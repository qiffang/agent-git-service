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
	p := NewPool()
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
	p := NewPool()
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
	p := NewPool()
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
			err := NewPool().Run(t.Context(), "t", g, func(context.Context) error {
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
