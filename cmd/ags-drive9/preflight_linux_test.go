package main

import (
	"context"
	"errors"
	"os"
	"syscall"
	"testing"

	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
)

func TestAdvertisement(t *testing.T) {
	const head = "Content-Type: application/x-git-upload-pack-advertisement\r\n\r\n"
	const pkt = "001e# service=git-upload-pack\n"
	for _, raw := range []string{"", head, pkt + "0000", head + pkt, head + "0000"} {
		if validAdvertisement([]byte(raw)) {
			t.Fatal("invalid advertisement accepted")
		}
	}
	if !validAdvertisement([]byte(head + pkt + "00000000")) {
		t.Fatal("valid advertisement rejected")
	}
}

func TestPreflight(t *testing.T) {
	slot := native.Resources{MemoryBytes: 512 << 20, Processes: 64, TmpBytes: 64 << 20, FileDescriptors: 256, BytesPerSecond: 64 << 20}
	c := config{slot: slot, limits: gateway.ReadLimits{UID: 65534, GID: 65534, IDBytes: 65536, TmpBytes: 32 << 20}}
	check := func(t *testing.T, ctx context.Context, path string) error {
		parent, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer parent.Close()
		pool, err := native.NewPool(slot, slot)
		if err != nil {
			t.Fatal(err)
		}
		err = preflight(ctx, c, parent, pool)
		if drained, e := pool.Shutdown(t.Context()); !drained || e != nil {
			t.Fatal(drained, e)
		}
		return err
	}
	dir := t.TempDir()
	if err := check(t, t.Context(), dir); !errors.Is(err, syscall.EINVAL) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := check(t, ctx, dir); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	t.Run("kernel", func(t *testing.T) {
		path, ok := os.LookupEnv("AGS_TEST_CGROUP_PARENT")
		if !ok {
			t.Skip("requires an isolated Linux runtime with AGS helpers")
		}
		if err := check(t, t.Context(), path); err != nil {
			t.Fatal(err)
		}
	})
}
