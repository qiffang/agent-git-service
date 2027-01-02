//go:build darwin || linux

// Package fdlimit lowers descriptor limits in dedicated child processes.
package fdlimit

import (
	"strconv"
	"syscall"
)

// Valid requires room for inherited descriptors 0 through 9 and a finite ceiling.
func Valid(n uint64) bool { return n >= 10 && n != ^uint64(0) }

// Apply runs before either helper opens the operation's resources.
func Apply(args []string) error {
	if len(args) != 1 {
		return syscall.EINVAL
	}
	n, err := strconv.ParseUint(args[0], 10, 64)
	if err != nil || !Valid(n) || strconv.FormatUint(n, 10) != args[0] {
		return syscall.EINVAL
	}
	var cur syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &cur); err != nil {
		return err
	}
	n = min(n, cur.Cur, cur.Max)
	if !Valid(n) {
		return syscall.EINVAL
	}
	want := syscall.Rlimit{Cur: n, Max: n}
	// Use syscall.Setrlimit to clear Go's saved pre-runtime soft limit
	// so exec of Git inherits the same ceiling.
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &want); err != nil {
		return err
	}
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &cur); err != nil {
		return err
	}
	if cur != want {
		return syscall.EPERM
	}
	return nil
}
