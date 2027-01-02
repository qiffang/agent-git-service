package native

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type starting struct {
	group
	entered, proceed chan struct{}
}

func (g *starting) Start(context.Context) error { close(g.entered); <-g.proceed; return nil }
func TestCanceledStartup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testNativePool()
		g := &starting{entered: make(chan struct{}), proceed: make(chan struct{})}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var called atomic.Bool
		done := make(chan error, 1)
		go func() { done <- p.Run(ctx, "a", g, func(context.Context) error { called.Store(true); return nil }) }()
		<-g.entered
		cancel()
		synctest.Wait()
		p.mu.Lock()
		held := p.active == 1 && p.residual == 0
		p.mu.Unlock()
		if !held || g.stopped.Load() != 3 {
			t.Fatal("early release or incomplete cleanup")
		}
		time.Sleep(p.cleanupLimit + time.Millisecond)
		err := <-done
		if !errors.Is(err, ErrResidual) || !errors.Is(err, context.Canceled) || p.active != 1 || p.residual != 1 || !p.Ready() {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(p.residualLimit + time.Millisecond)
		synctest.Wait()
		if p.Ready() || p.active != 1 {
			t.Fatal("did not drain")
		}
		close(g.proceed)
		synctest.Wait()
		if p.Ready() || called.Load() {
			t.Fatal("operation executed or pod readmitted")
		}
	})
}
func TestQueueCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testNativePool()
		for n := range 8 {
			if e := p.acquire(t.Context(), fmt.Sprint(n)); e != nil {
				t.Fatal(e)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 32)
		for n := range 32 {
			go func() { done <- p.acquire(ctx, fmt.Sprint(n+10)) }()
		}
		synctest.Wait()
		p.mu.Lock()
		waiting := p.waiting
		p.mu.Unlock()
		if waiting != 32 || p.acquire(ctx, "extra") != ErrUnavailable {
			t.Fatal("queue bound")
		}
		cancel()
		for range 32 {
			if e := <-done; !errors.Is(e, context.Canceled) {
				t.Fatal(e)
			}
		}
		if p.waiting != 0 || p.active != 8 {
			t.Fatal("waiter leaked")
		}
	})
}

func TestTenantQueueAndDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testNativePool()
		for n := range 8 {
			if err := p.acquire(t.Context(), fmt.Sprint(n)); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 3)
		for _, id := range []string{"a", "a", "b"} {
			go func() { done <- p.acquire(ctx, id) }()
		}
		synctest.Wait()
		if p.acquire(ctx, "a") != ErrTenantBusy {
			t.Fatal("queue monopolized")
		}
		cancel()
		for range 3 {
			if <-done != context.Canceled {
				t.Fatal("wrong admission")
			}
		}
		if len(p.queuedByTenant) != 0 {
			t.Fatal("leaked queue keys")
		}
	})
	synctest.Test(t, func(t *testing.T) {
		p := testNativePool()
		g := &group{pipes: make(chan struct{})}
		unknown := errors.New("lost result")
		start := time.Now()
		err := p.Run(t.Context(), "a", g, func(ctx context.Context) error { <-g.pipes; return unknown })
		if !errors.Is(err, unknown) || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 15*time.Minute || p.active != 0 {
			t.Fatal(err)
		}
	})
}
