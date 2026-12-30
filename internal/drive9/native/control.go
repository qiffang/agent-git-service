package native

import (
	"strconv"
	"strings"
)

// Only a complete cgroup.events snapshot with exactly one populated
// field can confirm that the group and its descendants have no tasks.
func checkEmpty(events string) error {
	if !strings.HasSuffix(events, "\n") {
		return ErrResidual
	}
	found := false
	for line := range strings.Lines(events) {
		k, v, ok := strings.Cut(strings.TrimSuffix(line, "\n"), " ")
		if !ok || k == "" || strings.ContainsAny(k, "\t\r") {
			return ErrResidual
		}
		if _, err := strconv.ParseUint(v, 10, 64); err != nil {
			return ErrResidual
		}
		if k == "populated" {
			if found || v != "0" {
				return ErrResidual
			}
			found = true
		}
	}
	if !found {
		return ErrResidual
	}
	return nil
}

// Limits are configured on a fresh, empty leaf before either helper starts.
func configureLeaf(r Resources, write func(string, string) error, read func(string) (string, error)) error {
	if r.MemoryBytes == 0 || r.Processes == 0 {
		return ErrUnavailable
	}
	for _, item := range []struct {
		name  string
		value uint64
	}{{"memory.max", r.MemoryBytes}, {"pids.max", r.Processes}} {
		value := strconv.FormatUint(item.value, 10)
		if err := write(item.name, value); err != nil {
			return err
		}
		got, err := read(item.name)
		if err != nil {
			return err
		}
		if got != value+"\n" {
			return ErrUnavailable
		}
	}
	return nil
}

// Probe the actual kill operation only on a freshly created, empty,
// exclusively owned leaf. Reject unavailable controls before launch.
func probeLeaf(read func(string) (string, error), write func(string, string) error) error {
	events, err := read("cgroup.events")
	if err != nil {
		return err
	}
	if err = checkEmpty(events); err != nil {
		return err
	}
	return write("cgroup.kill", "1")
}
