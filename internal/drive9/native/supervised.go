//go:build darwin || linux

package native

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"
)

type processControl interface {
	launch(*exec.Cmd) error
	kill() error
	verify() error
	remove() error
	closeDir() error
}

// Supervised adds process accounting to a fresh resource group. Pool
// owns its lifecycle, including teardown after a partial Start.
type Supervised struct {
	scratch, workDir     string
	watch                connectionWatch
	base                 Group
	create               func() (processControl, error)
	mu                   sync.Mutex
	control              processControl
	attempted, stopped   bool
	stopOnce, verifyOnce sync.Once
	stopErr, verifyErr   error
}

func (g *Supervised) Start(ctx context.Context) error {
	g.mu.Lock()
	if g.attempted || g.stopped || ctx.Err() != nil {
		g.mu.Unlock()
		return ErrUnavailable
	}
	g.attempted = true
	g.mu.Unlock()
	if err := g.base.Start(ctx); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopped || ctx.Err() != nil {
		return ErrUnavailable
	}
	if g.scratch != "" {
		dir, err := os.MkdirTemp(g.scratch, "ags-")
		g.workDir = dir
		return err
	}
	c, err := g.create()
	if err != nil {
		if errors.Is(err, ErrResidual) {
			g.verifyErr = err
		}
		return err
	}
	g.control = c
	return nil
}

// Serialize fork with the stop barrier. Do not hold the lock while
// waiting for the child's handshake or exit.
func (g *Supervised) launch(cmd *exec.Cmd) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.stopped && g.workDir != "" {
		return cmd.Start()
	}
	if g.stopped || g.control == nil {
		return ErrUnavailable
	}
	return g.control.launch(cmd)
}

func (g *Supervised) StopFilesystem() error { return g.base.StopFilesystem() }
func (g *Supervised) ClosePipes() error     { return g.base.ClosePipes() }

func (g *Supervised) StopProcesses() error {
	g.stopOnce.Do(func() {
		g.mu.Lock()
		g.stopped = true
		c := g.control
		g.mu.Unlock()
		base := make(chan error, 1)
		go func() { base <- g.base.StopProcesses() }()
		if c != nil {
			g.stopErr = c.kill()
		}
		g.stopErr = errors.Join(g.stopErr, <-base)
	})
	return g.stopErr
}

// Pool calls Verify after all stop methods and the operation have joined.
func (g *Supervised) Verify() error {
	g.verifyOnce.Do(func() {
		if g.control != nil {
			g.verifyErr = disposeLeaf(g.control)
		}
		if g.workDir != "" {
			g.verifyErr = os.RemoveAll(g.workDir)
		}
		g.verifyErr = errors.Join(g.verifyErr, g.watch.verifyGone(), g.watch.verifyHandles(), g.base.Verify())
	})
	return g.verifyErr
}

// No command has been started. Only incomplete rollback keeps the slot.
func rollbackLeaf(cause error, remove, closeDir func() error) error {
	if err := errors.Join(remove(), closeDir()); err != nil {
		return errors.Join(cause, ErrResidual, err)
	}
	return cause
}

// SIGKILL does not synchronously drain a subtree. Retry only positive
// evidence of tasks or a busy removal, keeping the descriptor until done.
func disposeLeaf(c processControl) (err error) {
	defer func() {
		if e := c.closeDir(); e != nil {
			err = errors.Join(err, ErrResidual, e)
		}
	}()
	deadline := time.Now().Add(30 * time.Second)
	for {
		e := c.verify()
		if e != nil && e != errPopulated {
			return errors.Join(ErrResidual, e, c.remove())
		}
		if e == nil {
			e = c.remove()
			if e == nil {
				return nil
			}
			if !errors.Is(e, syscall.EBUSY) {
				return errors.Join(ErrResidual, e)
			}
		}
		if !time.Now().Before(deadline) {
			return errors.Join(ErrResidual, e)
		}
		if killErr := c.kill(); killErr != nil {
			return errors.Join(ErrResidual, killErr, c.remove())
		}
		time.Sleep(50 * time.Millisecond)
	}
}
