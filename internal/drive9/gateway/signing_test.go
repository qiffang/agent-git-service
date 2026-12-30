package gateway

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
)

func TestSignedBinding(t *testing.T) {
	s, _, _, _ := setup(t, func(context.Context, *Operation) error { return nil })
	c := s.credentials("result|op|t|ws|1")
	if c.RequireTransportSecurity() {
		t.Fatal("unexpected TLS requirement")
	}
	now := time.Now().UnixMilli()
	const nonce = "0123456789abcdef0123456789abcdef"
	check := func(h map[string]string) bool {
		return s.authenticated(metadata.NewIncomingContext(t.Context(), metadata.New(h)), c.binding)
	}
	for _, k := range []string{timestampHeader, bindingHeader, nonceHeader, signatureHeader} {
		h := c.headers(now, nonce)
		md := metadata.New(h)
		md.Append(k, h[k])
		if s.authenticated(metadata.NewIncomingContext(t.Context(), md), c.binding) {
			t.Fatal("duplicate", k)
		}
		delete(h, k)
		if check(h) {
			t.Fatal("missing", k)
		}
	}
	h := c.headers(now, nonce)
	h["authorization"] = "forbidden"
	if check(h) || check(c.headers(now-61000, nonce)) || check(c.headers(now+65000, nonce)) || check(c.headers(now, strings.ToUpper(nonce))) || check(c.headers(now, "")) {
		t.Fatal("invalid metadata")
	}
	h = c.headers(now, nonce)
	h[nonceHeader] = strings.Repeat("a", 32)
	if check(h) {
		t.Fatal("changed nonce")
	}
	if !check(c.headers(now, nonce)) || check(c.headers(now+1, nonce)) {
		t.Fatal("replay")
	}
}
func TestWindow(t *testing.T) {
	w := replayWindow{capacity: 1}
	a, b := [32]byte{1}, [32]byte{2}
	const now = 1000000
	if w.accept(now, now-skewMS-1, a) || w.accept(now, now+skewMS+1, a) || !w.accept(now, now+skewMS, a) {
		t.Fatal("skew")
	}
	if w.accept(now, now, b) || w.accept(now+2*skewMS, now+skewMS, a) {
		t.Fatal("eviction")
	}
	if !w.accept(now+2*skewMS+1, now+skewMS+1, b) || w.accept(now, now, a) {
		t.Fatal("expiry")
	}
}
func TestConcurrentReplay(t *testing.T) {
	s, _, _, _ := setup(t, func(context.Context, *Operation) error { return nil })
	ctx := signed(t.Context(), s, "binding")
	var wg sync.WaitGroup
	var accepted atomic.Int32
	for range 32 {
		wg.Go(func() {
			if s.authenticated(ctx, "binding") {
				accepted.Add(1)
			}
		})
	}
	wg.Wait()
	if accepted.Load() != 1 {
		t.Fatal(accepted.Load())
	}
}
func TestTransportRejectsIncompleteTLS(t *testing.T) {
	bad := filepath.Join(t.TempDir(), "invalid")
	if e := os.WriteFile(bad, []byte("invalid"), 0600); e != nil {
		t.Fatal(e)
	}
	for _, config := range []Transport{{CAFile: bad}, {KeyFile: bad}, {CAFile: bad, CertFile: bad, KeyFile: bad}, {CAFile: bad + ".missing", CertFile: bad, KeyFile: bad}} {
		if _, err := config.load(); err == nil {
			t.Fatal("silent downgrade")
		}
	}
}

func TestSigningVectorAndFormat(t *testing.T) {
	s, _, _, _ := setup(t, func(context.Context, *Operation) error { return nil })
	c := s.credentials("result|o|t|ws|2")
	const nonce = "0123456789abcdef0123456789abcdef"
	// Independently calculated using Python hmac.digest with the test fixture.
	if c.headers(1798718400123, nonce)[signatureHeader] != "47662657f7421a9e1f729db4e19a6e6d94e0ca1c25442d93f11ccfa77e3ad600" {
		t.Fatal("wire signature mismatch")
	}
	h := c.headers(time.Now().UnixMilli(), nonce)
	orig := h[timestampHeader]
	for _, stamp := range []string{"+" + orig, "-" + orig, "0" + orig, " " + orig, orig + "|", "9223372036854775808"} {
		h[timestampHeader] = stamp
		h[signatureHeader] = signature(c.key, stamp, nonce, c.binding)
		if s.authenticated(metadata.NewIncomingContext(t.Context(), metadata.New(h)), c.binding) {
			t.Fatal(stamp)
		}
	}
	if len(s.replay.seen) != 0 {
		t.Fatal("invalid timestamp consumed replay budget")
	}
}

func TestClockRollback(t *testing.T) {
	w := replayWindow{capacity: 4}
	a, b, c := [32]byte{1}, [32]byte{2}, [32]byte{3}
	const now = 1000000
	if !w.accept(now, now, a) || !w.accept(now-3000, now-3000, b) || w.accept(now-3000, now, a) {
		t.Fatal("rollback")
	}
	if !w.accept(now+120001, now+120001, c) || w.accept(now, now, a) {
		t.Fatal("retired replay")
	}
	if !w.accept(now+119000, now+119000, a) {
		t.Fatal("fresh after rollback")
	}
}
func TestEpochCapacity(t *testing.T) {
	s, w, _, st := setup(t, func(context.Context, *Operation) error { return nil })
	s.replay.capacity = 1
	if !s.authenticated(w.ctx, st.SessionId+"|t|ws|1") || s.authenticated(signed(t.Context(), s, "other"), "other") {
		t.Fatal("foreground capacity")
	}
	s.epochs.capacity = 2
	const initBinding = "init|init:1:1|t|ws|1|1|0"
	if !s.authenticated(signed(t.Context(), s, initBinding), initBinding) {
		t.Fatal("initialization shares foreground capacity")
	}
	ctx := signed(t.Context(), s, "epoch|c|t|ws|1")
	if !s.authenticated(ctx, "epoch|c|t|ws|1") || s.authenticated(ctx, "epoch|c|t|ws|1") {
		t.Fatal("epoch capacity")
	}
	if s.authenticated(signed(t.Context(), s, initBinding), initBinding) {
		t.Fatal("initialization ignored epoch capacity")
	}
}
