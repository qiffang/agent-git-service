//go:build linux || darwin

package native

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"reflect"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

type fakeControl struct {
	calls []string
	fail  string
	block chan struct{}
}

func (f *fakeControl) step(action string) error {
	f.calls = append(f.calls, action)
	if f.fail == action {
		return io.ErrClosedPipe
	}
	return nil
}
func (f *fakeControl) launch(*exec.Cmd) error {
	if f.block != nil {
		<-f.block
	}
	return f.step("launch")
}
func (f *fakeControl) kill() error     { return f.step("kill") }
func (f *fakeControl) verify() error   { return f.step("verify") }
func (f *fakeControl) closeDir() error { return f.step("close") }
func (f *fakeControl) remove() error   { return f.step("remove") }

func TestSupervisedLifecycle(t *testing.T) {
	for _, fail := range []string{"", "create", "partial", "launch", "kill", "verify", "remove", "close", "base"} {
		t.Run(fail, func(t *testing.T) {
			p := testNativePool()
			base := new(group)
			if fail == "base" {
				base.verifyErr = io.ErrClosedPipe
			}
			c := &fakeControl{fail: fail}
			g := &Supervised{base: base, create: func() (processControl, error) {
				if fail == "partial" {
					return nil, errors.Join(io.ErrClosedPipe, ErrResidual)
				}
				if err := c.step("create"); err != nil {
					return nil, err
				}
				return c, nil
			}}
			if g.launch(nil) != ErrUnavailable {
				t.Fatal("launch before start")
			}
			err := p.Run(t.Context(), "t", g, func(context.Context) error {
				if err := g.launch(nil); err != nil {
					return err
				}
				return g.launch(nil)
			})
			residual := fail == "partial" || fail == "kill" || fail == "verify" || fail == "remove" || fail == "base" || fail == "close"
			if (err == nil) != (fail == "") || (fail != "" && !errors.Is(err, io.ErrClosedPipe)) || errors.Is(err, ErrResidual) != residual || (p.active != 0) != residual {
				t.Fatal(err, p.active)
			}
			if g.launch(nil) != ErrUnavailable || g.Start(t.Context()) != ErrUnavailable {
				t.Fatal("reopened")
			}
			_ = g.StopProcesses()
			_ = g.Verify()
			want := []string{"create", "launch", "launch", "kill", "verify", "remove", "close"}
			switch fail {
			case "create":
				want = want[:1]
			case "partial":
				want = nil
			case "launch":
				want = append(want[:2:2], want[3:]...)
			}
			if !reflect.DeepEqual(c.calls, want) || base.stopped.Load() != 3 {
				t.Fatal(c.calls, base.stopped.Load())
			}
		})
	}
}

func TestSupervisedStopDuringLaunch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &fakeControl{block: make(chan struct{})}
		g := &Supervised{base: new(group), create: func() (processControl, error) { return c, nil }}
		if err := g.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		launched, stopped := make(chan error, 1), make(chan error, 1)
		go func() { launched <- g.launch(nil) }()
		synctest.Wait()
		go func() { stopped <- g.StopProcesses() }()
		if g.mu.TryLock() {
			g.mu.Unlock()
			t.Fatal("launch not serialized")
		}
		if len(stopped) != 0 || len(c.calls) != 0 {
			t.Fatal("kill raced fork")
		}
		close(c.block)
		if <-launched != nil || <-stopped != nil || g.launch(nil) != ErrUnavailable || !reflect.DeepEqual(c.calls, []string{"launch", "kill"}) {
			t.Fatal(c.calls)
		}
	})
}

type drainingControl struct {
	fakeControl
	populated, busy int
}

func (c *drainingControl) verify() error {
	if c.populated > 0 {
		c.populated--
		return checkEmpty("populated 1\n")
	}
	return c.fakeControl.verify()
}
func (c *drainingControl) remove() error {
	if c.busy > 0 {
		c.busy--
		return errors.Join(ErrResidual, syscall.EBUSY)
	}
	return c.fakeControl.remove()
}

func TestSupervisedDrain(t *testing.T) {
	for _, tc := range []struct {
		name            string
		populated, busy int
		retained        bool
	}{
		{"async kill", 2, 0, false}, {"busy after empty", 0, 2, false}, {"both", 1, 1, false}, {"never empty", 1000, 0, true}, {"never removable", 0, 1000, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := testNativePool()
				c := &drainingControl{populated: tc.populated, busy: tc.busy}
				g := &Supervised{base: new(group), create: func() (processControl, error) { return c, nil }}
				start := time.Now()
				err := p.Run(t.Context(), "t", g, success)
				if tc.retained {
					if !errors.Is(err, ErrResidual) {
						t.Fatal(err)
					}
					time.Sleep(31 * time.Second)
					synctest.Wait()
					if p.Ready() || p.active != 1 || p.residual != 1 {
						t.Fatal("unconfirmed group reused")
					}
				} else if err != nil || p.active != 0 || !p.Ready() || time.Since(start) < 100*time.Millisecond {
					t.Fatal("transient failure retained", err, p.active)
				}
				if c.calls[len(c.calls)-1] != "close" || c.calls[0] != "kill" {
					t.Fatal(c.calls)
				}
			})
		})
	}
}
func TestSupervisedPreflightRollback(t *testing.T) {
	for _, failure := range []string{"missing", "denied", "malformed", "populated", "remove", "close"} {
		t.Run(failure, func(t *testing.T) {
			p := testNativePool()
			c := &fakeControl{fail: failure}
			g := &Supervised{base: new(group), create: func() (processControl, error) {
				err := probeLeaf(func(string) (string, error) {
					switch failure {
					case "missing":
						return "", os.ErrNotExist
					case "malformed":
						return "bad\n", nil
					case "populated":
						return "populated 1\n", nil
					}
					return "populated 0\n", nil
				}, func(string, string) error { return os.ErrPermission })
				return nil, rollbackLeaf(err, c.remove, c.closeDir)
			}}
			err := p.Run(t.Context(), "t", g, func(context.Context) error { t.Error("started"); return nil })
			retained := failure == "remove" || failure == "close"
			if err == nil || errors.Is(err, ErrResidual) != retained || (p.active != 0) != retained || !reflect.DeepEqual(c.calls, []string{"remove", "close"}) {
				t.Fatal(err, p.active, c.calls)
			}
		})
	}
}

func TestSupervisedConnectionCleanup(t *testing.T) {
	for _, mode := range []string{"gone", "lost-ready", "lookup", "close", "parent-mount"} {
		t.Run(mode, func(t *testing.T) {
			p := testNativePool()
			g := &Supervised{base: new(group), create: func() (processControl, error) { return new(fakeControl), nil }}
			closed := 0
			err := p.Run(t.Context(), "t", g, func(context.Context) error {
				g.watch.pending = true
				if mode == "parent-mount" {
					g.watch.parent = func() error { return ErrResidual }
				}
				g.watch.closeDir = func() error {
					closed++
					if mode == "close" {
						return io.ErrClosedPipe
					}
					return nil
				}
				if mode == "lost-ready" {
					return io.ErrUnexpectedEOF
				}
				g.watch.id = 42
				g.watch.exists = func(uint32) (bool, error) {
					if mode == "lookup" {
						return false, io.ErrClosedPipe
					}
					return false, nil
				}
				return nil
			})
			_ = g.Verify()
			if closed != 1 || (err == nil) != (mode == "gone") || errors.Is(err, ErrResidual) != (mode != "gone") || (p.active != 0) != (mode != "gone") {
				t.Fatal(closed, err, p.active)
			}
		})
	}
}

func TestRetainedHandleKeepsSlot(t *testing.T) {
	for _, mode := range []string{"closed", "socket", "file"} {
		t.Run(mode, func(t *testing.T) {
			pool := testNativePool()
			g := &Supervised{base: new(group), create: func() (processControl, error) { return new(fakeControl), nil }}
			conn, file, err := privatePair(&g.watch)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			defer file.Close()
			err = pool.Run(t.Context(), "t", g, func(context.Context) error {
				if mode != "socket" {
					if e := conn.Close(); e != nil {
						return e
					}
				}
				if mode != "file" {
					return file.Close()
				}
				return nil
			})
			retained := mode != "closed"
			if (err != nil) != retained || errors.Is(err, ErrResidual) != retained || (pool.active != 0) != retained {
				t.Fatal(err, pool.active)
			}
		})
	}
}
