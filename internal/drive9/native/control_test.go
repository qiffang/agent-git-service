package native

import (
	"errors"
	"io"
	"os"
	"testing"
)

func TestEmptyLeaf(t *testing.T) {
	for _, s := range []string{"populated 0\n", "frozen 0\npopulated 0\nextra 12\n"} {
		if err := checkEmpty(s); err != nil {
			t.Fatal(s, err)
		}
	}
	for _, s := range []string{"", "frozen 0\n", "populated 1\n", "populated 0", "populated 0\npopulated 0\n", "populated 0\nbad\n", "populated 00\n", "populated 0\nfrozen x\n"} {
		if !errors.Is(checkEmpty(s), ErrResidual) {
			t.Fatalf("accepted %q", s)
		}
	}
}
func TestConfigureLeaf(t *testing.T) {
	for _, fail := range []string{"", "memory.max", "pids.max", "read", "mismatch", "zero"} {
		r := Resources{MemoryBytes: 1 << 20, Processes: 64}
		if fail == "zero" {
			r.Processes = 0
		}
		values := map[string]string{}
		err := configureLeaf(r, func(k, v string) error {
			if k == fail {
				return io.ErrClosedPipe
			}
			values[k] = v
			return nil
		}, func(k string) (string, error) {
			switch fail {
			case "read":
				return "", io.ErrClosedPipe
			case "mismatch":
				return "max\n", nil
			}
			return values[k] + "\n", nil
		})
		if fail == "" {
			if err != nil || values["memory.max"] != "1048576" || values["pids.max"] != "64" {
				t.Fatal(values, err)
			}
		} else if err == nil || (fail != "pids.max" && values["pids.max"] != "") || (fail == "zero" && len(values) != 0) {
			t.Fatal(fail, values, err)
		}
	}
}

func TestProbeLeaf(t *testing.T) {
	for _, tc := range []struct {
		events           string
		readErr, killErr error
		called           bool
	}{
		{"", io.EOF, nil, false}, {"populated 1\n", nil, nil, false}, {"populated 0", nil, nil, false},
		{"populated 0\n", nil, os.ErrNotExist, true}, {"populated 0\n", nil, os.ErrPermission, true}, {"populated 0\n", nil, nil, true},
	} {
		called := false
		err := probeLeaf(func(name string) (string, error) {
			if name != "cgroup.events" {
				t.Fatal(name)
			}
			return tc.events, tc.readErr
		}, func(name, value string) error {
			if name != "cgroup.kill" || value != "1" {
				t.Fatal(name, value)
			}
			called = true
			return tc.killErr
		})
		if called != tc.called || (err == nil) != (tc.called && tc.killErr == nil) {
			t.Fatal(tc, err)
		}
	}
}
