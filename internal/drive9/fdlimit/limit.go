//go:build darwin || linux

// Package fdlimit lowers descriptor limits in dedicated child processes.
package fdlimit

import (
	"strconv"
	"syscall"
)

// Apply runs before either helper opens the operation's resources. The
// writable init protocol inherits descriptors 0 through 9 inclusive.
func Apply(args []string) error {
	if len(args) != 1 {
		return syscall.EINVAL
	}
	n, err := strconv.ParseUint(args[0], 10, 64)
	if err != nil || n < 10 || strconv.FormatUint(n, 10) != args[0] || n == ^uint64(0) {
		return syscall.EINVAL
	}
	var cur syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &cur); err != nil {
		return err
	}
	n = min(n, cur.Cur, cur.Max)
	if n < 10 {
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
