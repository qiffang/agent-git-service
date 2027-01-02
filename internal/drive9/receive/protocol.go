// Package receive binds a proc-receive exchange to a frozen push request.
package receive

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"strings"
	"sync/atomic"

	"github.com/go-git/go-git/v5/plumbing"
)

var (
	ErrProtocol = errors.New("invalid proc-receive request")
	ErrUnknown  = errors.New("indeterminate reference publication")
)

const zero = "0000000000000000000000000000000000000000"

type Update struct{ Old, New, Ref string }
type Intent struct {
	Updates             []Update
	Atomic, PushOptions bool
	Options             []string
	ShallowOIDs         []string
	ReportV2            bool
	SideBand64K         bool
}

// Publish drains file writes and returns durable per-ref outcomes only.
type Publish func(context.Context, Intent) (map[string]bool, error)
type Gate struct {
	used                    atomic.Bool
	confirmed               atomic.Pointer[map[string]bool]
	sideband                bool
	expected                map[string]Update
	atomicPush, readOptions bool
	options                 []string
	publish                 Publish
}

func parse(s string) (Update, error) {
	f := strings.Split(s, " ")
	if len(f) != 3 || !strings.HasPrefix(f[2], "refs/") || plumbing.ReferenceName(f[2]).Validate() != nil || strings.ContainsAny(f[2], "\x00\r\n") || f[0] == zero && f[1] == zero {
		return Update{}, ErrProtocol
	}
	for _, oid := range f[:2] {
		if len(oid) != 40 || strings.ToLower(oid) != oid {
			return Update{}, ErrProtocol
		}
		if _, err := hex.DecodeString(oid); err != nil {
			return Update{}, ErrProtocol
		}
	}
	return Update{f[0], f[1], f[2]}, nil
}
func New(i Intent, p Publish) (*Gate, error) {
	if len(i.Options) > 0 && !i.PushOptions || p == nil || len(i.Updates) == 0 || len(i.Updates) > 4096 || len(i.Options) > 4096 {
		return nil, ErrProtocol
	}
	g := &Gate{sideband: i.SideBand64K, expected: map[string]Update{}, atomicPush: i.Atomic, readOptions: i.PushOptions, options: append([]string(nil), i.Options...), publish: p}
	total := 0
	for _, u := range i.Updates {
		line := u.Old + " " + u.New + " " + u.Ref
		total += len(line) + 5
		if total > 1<<20 || len(line)+5 > 65520 {
			return nil, ErrProtocol
		}
		if v, e := parse(line); e != nil || v != u {
			return nil, ErrProtocol
		}
		if _, found := g.expected[u.Ref]; found {
			return nil, ErrProtocol
		}
		g.expected[u.Ref] = u
	}
	for _, o := range i.Options {
		total += len(o) + 4
		if total > 1<<20 || len(o)+4 > 65520 || strings.ContainsAny(o, "\x00\n") {
			return nil, ErrProtocol
		}
	}
	return g, nil
}
func packet(w io.Writer, s string) error {
	if len(s)+4 > 65520 {
		return ErrProtocol
	}
	_, err := io.WriteString(w, fmt.Sprintf("%04x", len(s)+4)+s)
	return err
}
func flush(w io.Writer) error { _, err := io.WriteString(w, "0000"); return err }
func read(r io.Reader) (string, bool, error) {
	var h [4]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return "", false, err
	}
	var n [2]byte
	if _, err := hex.Decode(n[:], h[:]); err != nil {
		return "", false, ErrProtocol
	}
	size := int(n[0])*256 + int(n[1])
	if size == 0 {
		return "", true, nil
	}
	if size < 4 || size > 65520 {
		return "", false, ErrProtocol
	}
	b := make([]byte, size-4)
	_, err := io.ReadFull(r, b)
	return string(b), false, err
}
func (g *Gate) negotiate(r io.Reader, w io.Writer) error {
	s, end, err := read(r)
	if err != nil || end {
		return ErrProtocol
	}
	if _, end, err = read(r); err != nil || !end {
		return ErrProtocol
	}
	version, features, _ := strings.Cut(strings.TrimSuffix(s, "\n"), "\x00")
	if version != "version=1" || features != "" && !printable(features) {
		return ErrProtocol
	}
	seen := map[string]bool{}
	for _, f := range strings.Fields(features) {
		if (f != "atomic" && f != "push-options") || seen[f] {
			return ErrProtocol
		}
		seen[f] = true
	}
	if seen["atomic"] != g.atomicPush || g.readOptions != seen["push-options"] {
		return ErrProtocol
	}

	if features != "" {
		version += "\x00" + features
	}
	if err := packet(w, version); err != nil {
		return err
	}
	return flush(w)
}
func (g *Gate) commands(r io.Reader) (Intent, error) {
	req := Intent{Atomic: g.atomicPush, PushOptions: g.readOptions}
	seen := map[string]bool{}
	for {
		s, end, err := read(r)
		if err != nil {
			return Intent{}, err
		}
		if end {
			break
		}
		u, err := parse(strings.TrimSuffix(s, "\n"))
		if err != nil || seen[u.Ref] || g.expected[u.Ref] != u {
			return Intent{}, ErrProtocol
		}
		seen[u.Ref] = true
		req.Updates = append(req.Updates, u)
	}
	if len(seen) == 0 || g.atomicPush && len(seen) != len(g.expected) {
		return Intent{}, ErrProtocol
	}
	if g.readOptions {
		for _, o := range g.options {
			s, end, err := read(r)
			if err != nil || end || s != o {
				return Intent{}, ErrProtocol
			}
			req.Options = append(req.Options, s)
		}
		if _, end, err := read(r); err != nil || !end {
			return Intent{}, ErrProtocol
		}
	}
	return req, nil
}

// Serve handles one private connection. The caller must abort the outer
// transport on any error, including loss of an acknowledgement after commit.
func (g *Gate) Serve(ctx context.Context, r io.Reader, w io.Writer) error {
	return g.ServeWithInstall(ctx, r, w, nil)
}

// ServeWithInstall installs staged objects only after validating the frozen
// command list and before the authority checks targets and publishes refs.
func (g *Gate) ServeWithInstall(ctx context.Context, r io.Reader, w io.Writer, install func(context.Context) error) error {
	if !g.used.CompareAndSwap(false, true) {
		return ErrProtocol
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := g.negotiate(r, w); err != nil {
		return err
	}
	req, err := g.commands(r)
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if install != nil {
		if err := install(ctx); err != nil {
			return err
		}
	}
	result, err := g.publish(ctx, req)
	if err != nil || len(result) != len(req.Updates) || ctx.Err() != nil {
		return ErrUnknown
	}
	for _, u := range req.Updates {
		ok, found := result[u.Ref]
		if !found || req.Atomic && result[req.Updates[0].Ref] != ok {
			return ErrUnknown
		}
	}
	for _, u := range req.Updates {
		status := "ng " + u.Ref + " denied"
		if result[u.Ref] {
			status = "ok " + u.Ref
		}
		if err := packet(w, status); err != nil {
			return errors.Join(ErrUnknown, err)
		}
	}
	if err := flush(w); err != nil {
		return errors.Join(ErrUnknown, err)
	}
	confirmed := maps.Clone(result)
	g.confirmed.Store(&confirmed)
	return nil
}
func printable(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < 32 || s[i] > 126 {
			return false
		}
	}
	return true
}
