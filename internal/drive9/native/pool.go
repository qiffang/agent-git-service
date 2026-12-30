// Package native supervises single-operation Git execution groups.
package native

import (
	"context"
	"errors"
	"sync"
	"time"
)

var (
	ErrTenantBusy  = errors.New("tenant execution limit")
	ErrUnavailable = errors.New("native execution capacity exhausted")
	ErrUnresolved  = errors.New("operation still pending after cancellation")
	ErrResidual    = errors.New("native execution cleanup unconfirmed")
)

type Pool struct {
	mu                                      sync.Mutex
	active, waiting, residual               int
	draining                                bool
	tenants, queuedByTenant                 map[string]int
	changed                                 chan struct{}
	queueLimit, cleanupLimit, residualLimit time.Duration
}

func NewPool() *Pool {
	return &Pool{queuedByTenant: make(map[string]int), tenants: make(map[string]int), changed: make(chan struct{}), queueLimit: 2 * time.Second, cleanupLimit: 5 * time.Second, residualLimit: 30 * time.Second}
}
func (p *Pool) signal() {
	close(p.changed)
	p.changed = make(chan struct{})
}
func (p *Pool) Ready() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.draining
}
func (p *Pool) acquire(ctx context.Context, tenant string) error {
	if tenant == "" {
		return ErrUnavailable
	}
	deadline := time.Now().Add(p.queueLimit)
	timeout := time.NewTimer(p.queueLimit)
	defer timeout.Stop()
	p.mu.Lock()
	defer p.mu.Unlock()
	queued := false
	defer func() {
		if queued {
			p.waiting--
			p.queuedByTenant[tenant]--
			if p.queuedByTenant[tenant] == 0 {
				delete(p.queuedByTenant, tenant)
			}
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if p.draining || !time.Now().Before(deadline) {
			return ErrUnavailable
		}
		if p.tenants[tenant] >= 2 {
			return ErrTenantBusy
		}
		if p.active < 8 {
			p.active++
			p.tenants[tenant]++
			return nil
		}
		if !queued {
			if p.queuedByTenant[tenant] >= 2 {
				return ErrTenantBusy
			}
			if p.waiting >= 32 {
				return ErrUnavailable
			}
			queued = true
			p.waiting++
			p.queuedByTenant[tenant]++
		}
		changed := p.changed
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			p.mu.Lock()
			return ctx.Err()
		case <-timeout.C:
			p.mu.Lock()
			return ErrUnavailable
		case <-changed:
			p.mu.Lock()
		}
	}
}

// Group owns any resources allocated during Start, including on failure.
// Stop methods must tolerate partial initialization and run concurrently.
// Start must serialize allocation against Stop and reject work after Stop.
// Verify returns nil only after all descendants, mounts, connections and
// handles are gone. No method may rely on reusable process names.
type Group interface {
	Start(context.Context) error
	StopProcesses() error
	StopFilesystem() error
	ClosePipes() error
	Verify() error
}

// Run returns bare ErrTenantBusy and ErrUnavailable only for admission
// failure. Failures during execution and cleanup are always wrapped.
// Run reserves capacity before Start. Cancellation triggers teardown even
// when the operation is blocked on an unresponsive child or filesystem.
func (p *Pool) Run(parent context.Context, tenant string, g Group, op func(context.Context) error) error {
	if g == nil || op == nil {
		return ErrUnavailable
	}
	if err := p.acquire(parent, tenant); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, 15*time.Minute)
	defer cancel()
	completed := make(chan struct{})
	var opErr error
	go func() {
		defer close(completed)
		if e := ctx.Err(); e != nil {
			opErr = e
			return
		}
		if e := g.Start(ctx); e != nil {
			opErr = e
			return
		}
		if e := ctx.Err(); e != nil {
			opErr = e
			return
		}
		opErr = op(ctx)
	}()
	var err error
	select {
	case <-completed:
	case <-ctx.Done():
		err = ctx.Err()
	}
	if err == nil {
		err = ctx.Err()
	}
	cancel()
	cleanup := p.release(tenant, g, completed)
	select {
	case <-completed:
		return errors.Join(err, opErr, cleanup)
	default:
		return errors.Join(err, cleanup, ErrUnresolved)
	}
}

func (p *Pool) release(tenant string, g Group, completed <-chan struct{}) error {
	deadline := time.Now().Add(p.residualLimit)
	result := make(chan error, 1)
	go func() {
		errorsCh := make(chan error, 3)
		for _, stop := range []func() error{g.StopProcesses, g.StopFilesystem, g.ClosePipes} {
			go func() { errorsCh <- stop() }()
		}
		err := errors.Join(<-errorsCh, <-errorsCh, <-errorsCh)
		if completed != nil {
			<-completed
		}
		result <- errors.Join(err, g.Verify())
	}()
	timer := time.NewTimer(p.cleanupLimit)
	defer timer.Stop()
	select {
	case err := <-result:
		if err == nil {
			p.free(tenant, false)
			return nil
		}
		p.quarantine(tenant, nil, deadline)
		return errors.Join(ErrResidual, err)
	case <-timer.C:
		p.quarantine(tenant, result, deadline)
		return ErrResidual
	}
}
func (p *Pool) quarantine(tenant string, result <-chan error, deadline time.Time) {
	p.mu.Lock()
	p.residual++
	if p.residual >= 2 {
		p.draining = true
		p.signal()
	}
	p.mu.Unlock()
	go func() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		select {
		case err := <-result:
			if err == nil {
				p.free(tenant, true)
				return
			}
			<-timer.C
		case <-timer.C:
		}
		p.mu.Lock()
		p.draining = true
		p.signal()
		p.mu.Unlock()
	}()
}
func (p *Pool) free(tenant string, residual bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if residual {
		p.residual--
	}
	p.active--
	p.tenants[tenant]--
	if p.tenants[tenant] == 0 {
		delete(p.tenants, tenant)
	}
	p.signal()
}
