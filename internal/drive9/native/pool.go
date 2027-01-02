// Package native supervises single-operation Git execution groups.
package native

import (
	"context"
	"errors"
	"sync"
	"time"
)

var (
	ErrSnapshotTooLarge = errors.New("repository snapshot exceeds disk limit")
	ErrTenantBusy       = errors.New("tenant execution limit")
	ErrUnavailable      = errors.New("native execution capacity exhausted")
	ErrUnresolved       = errors.New("operation still pending after cancellation")
	ErrResidual         = errors.New("native execution cleanup unconfirmed")
)

// Resources describes a pod budget or a worst-case reservation for one
// operation. Memory includes tmpfs charges and parent-side buffers.
type Resources struct {
	MemoryBytes, Processes, FileDescriptors, TmpBytes uint64
}

// LaunchLimits are supplied by the supervisor, never by Git clients.
type LaunchLimits struct {
	TmpBytes, FileDescriptors uint64
	MemoryBytes, Processes    uint64
	// Disk mode delays CGI pipe I/O until the repository fits on disk.
	SnapshotReady chan struct{}
}

func (p *Pool) LaunchLimits(tmp uint64) LaunchLimits {
	l := LaunchLimits{TmpBytes: tmp, FileDescriptors: p.perSlot.FileDescriptors}
	if p.disk {
		l.MemoryBytes, l.Processes = p.perSlot.MemoryBytes, p.perSlot.Processes
		l.SnapshotReady = make(chan struct{})
	}
	return l
}

type Pool struct {
	disk                                    bool
	perSlot                                 Resources
	capacity                                int
	mu                                      sync.Mutex
	active, waiting, residual, inflight     int
	draining, unclean                       bool
	tenants, queuedByTenant                 map[string]int
	changed                                 chan struct{}
	queueLimit, cleanupLimit, residualLimit time.Duration
}

// NewPool reserves a uniform share per slot. A slot remains charged until
// verified cleanup, including while its group is quarantined.
func NewPool(total, perSlot Resources) (*Pool, error) {
	if perSlot.MemoryBytes == 0 || perSlot.Processes == 0 || perSlot.FileDescriptors == 0 || perSlot.TmpBytes == 0 {
		return nil, ErrUnavailable
	}
	slots := min(uint64(8),
		total.MemoryBytes/perSlot.MemoryBytes,
		total.Processes/perSlot.Processes,
		total.FileDescriptors/perSlot.FileDescriptors,
		total.TmpBytes/perSlot.TmpBytes,
	)
	if slots == 0 {
		return nil, ErrUnavailable
	}
	return &Pool{
		perSlot:        perSlot,
		capacity:       int(slots),
		queuedByTenant: make(map[string]int),
		tenants:        make(map[string]int),
		changed:        make(chan struct{}),
		queueLimit:     2 * time.Second,
		cleanupLimit:   5 * time.Second,
		residualLimit:  30 * time.Second,
	}, nil
}

// NewDiskPool is the explicit staging mode. There is no automatic fallback
// when the delegated cgroup or FUSE device is unavailable.
func NewDiskPool(total, perSlot Resources) (*Pool, error) {
	p, err := NewPool(total, perSlot)
	if err == nil {
		p.disk = true
		p.queueLimit = 30 * time.Second
	}
	return p, err
}

// Reservation returns the fixed budget charged to each admitted operation.
func (p *Pool) Reservation() Resources { return p.perSlot }

func (p *Pool) signal() {
	close(p.changed)
	p.changed = make(chan struct{})
}
func (p *Pool) Ready() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.capacity > 0 && !p.draining
}
func (p *Pool) acquire(ctx context.Context, tenant string) error {
	if p.capacity == 0 || tenant == "" {
		return ErrUnavailable
	}
	deadline := time.Now().Add(p.queueLimit)
	timeout := time.NewTimer(p.queueLimit)
	defer timeout.Stop()
	p.mu.Lock()
	defer p.mu.Unlock()
	tenantLimit, queueLimit := 2, 32
	if p.disk {
		tenantLimit, queueLimit = 16, 64
	}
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
		if !p.disk && p.tenants[tenant] >= 2 {
			return ErrTenantBusy
		}
		if p.active < p.capacity && p.tenants[tenant] < 4 {
			p.active++
			p.inflight++
			p.tenants[tenant]++
			return nil
		}
		if !queued {
			if p.queuedByTenant[tenant] >= tenantLimit {
				return ErrTenantBusy
			}
			if p.waiting >= queueLimit {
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
	settled := make(chan struct{})
	go func() {
		errorsCh := make(chan error, 3)
		for _, stop := range []func() error{g.StopProcesses, g.StopFilesystem, g.ClosePipes} {
			go func() { errorsCh <- stop() }()
		}
		err := errors.Join(<-errorsCh, <-errorsCh, <-errorsCh)
		if completed != nil {
			<-completed
		}
		err = errors.Join(err, g.Verify())
		if err != nil {
			p.finishCleanup(err)
			result <- err
			return
		}
		// A successful late Verify must not race Shutdown reporting a
		// residual just before quarantine releases the slot.
		result <- nil
		<-settled
		p.finishCleanup(nil)
	}()
	timer := time.NewTimer(p.cleanupLimit)
	defer timer.Stop()
	select {
	case err := <-result:
		if err == nil {
			p.free(tenant, false)
			close(settled)
			return nil
		}
		p.quarantine(tenant, nil, deadline, settled)
		return errors.Join(ErrResidual, err)
	case <-timer.C:
		p.quarantine(tenant, result, deadline, settled)
		return ErrResidual
	}
}

// Publish cleanup errors before release can enqueue a failed slot.
func (p *Pool) finishCleanup(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.unclean = p.unclean || err != nil
	p.inflight--
	p.signal()
}

func (p *Pool) quarantine(tenant string, result <-chan error, deadline time.Time, settled chan<- struct{}) {
	p.mu.Lock()
	p.residual++
	if p.residual >= 2 {
		p.draining = true
		p.signal()
	}
	p.mu.Unlock()
	go func() {
		defer close(settled)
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
		p.unclean = true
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

// Drain permanently closes admission and wakes queued callers.
func (p *Pool) Drain() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.draining = true
	p.signal()
}

// Shutdown waits for the final use of group resources, including cleanup
// that outlived quarantine. A drained pool can still have failed verification.
func (p *Pool) Shutdown(ctx context.Context) (bool, error) {
	p.Drain()
	p.mu.Lock()
	defer p.mu.Unlock()
	for p.inflight != 0 {
		if err := ctx.Err(); err != nil {
			return false, errors.Join(ErrResidual, err)
		}
		changed := p.changed
		p.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
		}
		p.mu.Lock()
	}
	if p.unclean || p.residual != 0 {
		return true, ErrResidual
	}
	return true, nil
}
