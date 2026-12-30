//go:build darwin || linux

package fdlimit

import (
	"os"
	"os/exec"
	"syscall"
	"testing"
)

func TestInvalid(t *testing.T) {
	for _, args := range [][]string{nil, {"64", "128"}, {"0"}, {"9"}, {"-1"}, {"010"}, {"abc"}, {"18446744073709551615"}, {"18446744073709551616"}} {
		if err := Apply(args); err != syscall.EINVAL {
			t.Fatalf("%v: %v", args, err)
		}
	}
}

func TestChildLimit(t *testing.T) {
	const key = "AGS_TEST_CHILD_LIMIT"
	stage := os.Getenv(key)
	if stage == "set" {
		for _, v := range []string{"128", "256"} {
			if err := Apply([]string{v}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if stage == "set" || stage == "inherit" {
		var got syscall.Rlimit
		if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &got); err != nil || got.Cur != 128 || got.Max != 128 {
			t.Fatal(got, err)
		}
		if stage == "inherit" {
			return
		}
		stage = "inherit"
	} else {
		stage = "set"
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestChildLimit$")
	cmd.Env = []string{key + "=" + stage}
	if data, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, data)
	}
}
