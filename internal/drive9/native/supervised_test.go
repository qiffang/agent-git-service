//go:build linux || darwin

package native

import (
	"context"
	"errors"
	"io"
	"os/exec"
	"reflect"
	"testing"
	"testing/synctest"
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
func (f *fakeControl) kill() error    { return f.step("kill") }
func (f *fakeControl) verify() error  { return f.step("verify") }
func (f *fakeControl) dispose() error { return f.step("remove") }

func TestSupervisedLifecycle(t *testing.T) {
	for _, fail := range []string{"", "create", "partial", "launch", "kill", "verify", "remove", "base"} {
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
			residual := fail == "partial" || fail == "kill" || fail == "verify" || fail == "remove" || fail == "base"
			if (err == nil) != (fail == "") || (fail != "" && !errors.Is(err, io.ErrClosedPipe)) || errors.Is(err, ErrResidual) != residual || (p.active != 0) != residual {
				t.Fatal(err, p.active)
			}
			if g.launch(nil) != ErrUnavailable || g.Start(t.Context()) != ErrUnavailable {
				t.Fatal("reopened")
			}
			_ = g.StopProcesses()
			_ = g.Verify()
			want := []string{"create", "launch", "launch", "kill", "verify", "remove"}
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
