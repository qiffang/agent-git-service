package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

const (
	timestampHeader = "x-drive9-ags-timestamp"
	nonceHeader     = "x-drive9-ags-nonce"
	bindingHeader   = "x-drive9-ags-binding"
	signatureHeader = "x-drive9-ags-signature"
	skewMS          = int64(60000)
)

type bindingCredentials struct {
	key     []byte
	binding string
	tls     bool
}

func (c bindingCredentials) RequireTransportSecurity() bool { return c.tls }

func (c bindingCredentials) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var buf [16]byte
	rand.Read(buf[:])
	return c.headers(time.Now().UnixMilli(), hex.EncodeToString(buf[:])), nil
}

func (c bindingCredentials) headers(ms int64, nonce string) map[string]string {
	stamp := strconv.FormatInt(ms, 10)
	return map[string]string{timestampHeader: stamp, nonceHeader: nonce, bindingHeader: c.binding, signatureHeader: signature(c.key, stamp, nonce, c.binding)}
}

func signature(key []byte, stamp, nonce, binding string) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(stamp + "|" + nonce + "|" + binding))
	return hex.EncodeToString(mac.Sum(nil))
}

func (s *Server) credentials(binding string) bindingCredentials {
	return bindingCredentials{s.key, binding, s.requireTLS}
}

// Keep entries for the full interval in which a future-dated handshake
// could still be accepted. Never evict a live entry to make room.
type replayEntry struct {
	key   [32]byte
	until int64
}
type replayWindow struct {
	mu            sync.Mutex
	seen          map[[32]byte]struct{}
	queue         []replayEntry
	last, retired int64
	capacity      int
}

func (w *replayWindow) accept(now, stamp int64, key [32]byte) bool {
	if stamp <= w.retired || stamp < now-skewMS || stamp > now+skewMS {
		return false
	}
	w.last = max(w.last, now)
	for len(w.queue) > 0 && w.queue[0].until < now {
		// After a rollback, never admit a stamp that could belong to an
		// evicted entry, even if it is inside the wall clock window again.
		w.retired = max(w.retired, w.queue[0].until-skewMS)
		delete(w.seen, w.queue[0].key)
		w.queue = w.queue[1:]
	}
	if _, ok := w.seen[key]; ok || len(w.seen) >= w.capacity {
		return false
	}
	if w.seen == nil {
		w.seen = make(map[[32]byte]struct{})
	}
	w.seen[key] = struct{}{}
	w.queue = append(w.queue, replayEntry{key, w.last + 2*skewMS})
	return true
}

func (s *Server) authenticated(ctx context.Context, binding string) bool {
	if s.requireTLS {
		p, ok := peer.FromContext(ctx)
		if !ok || p == nil {
			return false
		}
		info, ok := p.AuthInfo.(credentials.TLSInfo)
		if !ok || len(info.State.VerifiedChains) == 0 {
			return false
		}
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok || len(md.Get("authorization")) != 0 {
		return false
	}
	single := func(name string) string {
		v := md.Get(name)
		if len(v) != 1 {
			return ""
		}
		return v[0]
	}
	stamp, nonce := single(timestampHeader), single(nonceHeader)
	ms, err := strconv.ParseInt(stamp, 10, 64)
	if err != nil || ms < 0 || strconv.FormatInt(ms, 10) != stamp || len(nonce) != 32 || single(bindingHeader) != binding {
		return false
	}
	for _, b := range []byte(nonce) {
		if !(b >= '0' && b <= '9' || b >= 'a' && b <= 'f') {
			return false
		}
	}
	if !hmac.Equal([]byte(single(signatureHeader)), []byte(signature(s.key, stamp, nonce, binding))) {
		return false
	}
	key := sha256.Sum256([]byte(nonce + "|" + binding))
	window := &s.replay
	if strings.HasPrefix(binding, "epoch|") || strings.HasPrefix(binding, "init|") {
		window = &s.epochs
	}
	window.mu.Lock()
	defer window.mu.Unlock()
	return window.accept(time.Now().UnixMilli(), ms, key)
}
