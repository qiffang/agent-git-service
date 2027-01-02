//go:build linux

package main

import (
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
)

type config struct {
	disk                                bool
	poll                                time.Duration
	listen, backend, token, dsn, parent string
	slot, total                         native.Resources
	limits                              gateway.ReadLimits
}

func environment() (config, bool) {
	c := config{
		listen:  os.Getenv("DRIVE9_AGS_LISTEN"),
		backend: os.Getenv("DRIVE9_GIT_BACKEND_ADDRESS"),
		token:   os.Getenv("DRIVE9_GIT_AGS_TOKEN"),
		dsn:     os.Getenv("DRIVE9_AGS_METADB_DSN"),
		parent:  os.Getenv("DRIVE9_AGS_CGROUP_DIR"),
	}
	if dir, ok := os.LookupEnv("DRIVE9_AGS_SCRATCH_DIR"); ok {
		if c.parent != "" || !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || dir == "/" {
			return config{}, false
		}
		c.disk, c.parent = true, dir
	}
	for _, v := range []string{c.listen, c.backend, c.token, c.dsn, c.parent} {
		if strings.TrimSpace(v) == "" {
			return config{}, false
		}
	}
	// Zero is invalid for every numeric option, including an explicit empty value.
	number := func(name string, fallback uint64) uint64 {
		v, set := os.LookupEnv("DRIVE9_AGS_" + name)
		if !set {
			return fallback
		}
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return 0
		}
		return n
	}
	ms := number("OUTBOX_POLL_MS", 1000)
	if ms < 50 || ms > 10000 {
		return config{}, false
	}
	c.poll = time.Duration(ms) * time.Millisecond
	slots := number("MAX_SLOTS", 4)
	uid, gid := number("EXEC_UID", 65534), number("EXEC_GID", 65534)
	if slots == 0 || slots > 8 || uid > math.MaxUint32 || gid > math.MaxUint32 {
		return config{}, false
	}
	c.limits = gateway.ReadLimits{UID: uint32(uid), GID: uint32(gid), IDBytes: 4 << 20, TmpBytes: number("LIMIT_TMP_BYTES", 32<<20), BodyBytes: int64(number("LIMIT_BODY_BYTES", 64<<20))}
	for _, d := range []struct {
		name       string
		fallback   uint64
		per, total *uint64
	}{
		{"SLOT_MEMORY_BYTES", 512 << 20, &c.slot.MemoryBytes, &c.total.MemoryBytes},
		{"SLOT_TMP_BYTES", 64 << 20, &c.slot.TmpBytes, &c.total.TmpBytes},
		{"SLOT_PIDS", 64, &c.slot.Processes, &c.total.Processes},
		{"SLOT_FDS", 256, &c.slot.FileDescriptors, &c.total.FileDescriptors},
	} {
		n := number(d.name, d.fallback)
		if n == 0 || n > math.MaxUint64/slots {
			return config{}, false
		}
		*d.per, *d.total = n, n*slots
	}
	return c, c.limits.SupportsSmartHTTP(c.slot)
}
