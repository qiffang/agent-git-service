package gitstore

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
)

func TestSessionMergeBase(t *testing.T) {
	type H = plumbing.Hash
	root, a, b, c, d, e := H{1}, H{2}, H{3}, H{4}, H{5}, H{6}
	graph := map[H][]H{root: nil, a: {root}, b: {root}, c: {a, b}, d: {b, a}, e: nil}
	for _, tc := range []struct {
		left, right, want H
		err               error
	}{
		{a, b, root, nil}, {a, c, a, nil}, {c, b, b, nil}, {a, e, H{}, nil}, {c, d, H{}, ErrMultipleMergeBases}, {a, H{7}, H{}, plumbing.ErrObjectNotFound},
	} {
		seen := map[H]bool{}
		got, err := sessionMergeBase(t.Context(), tc.left, tc.right, func(h H) (*object.Commit, error) {
			if seen[h] {
				t.Fatal("duplicate load")
			}
			seen[h] = true
			ps, ok := graph[h]
			if !ok {
				return nil, plumbing.ErrObjectNotFound
			}
			return &object.Commit{ParentHashes: ps}, nil
		})
		if got != tc.want || !errors.Is(err, tc.err) {
			t.Fatalf("%v: %v %v", tc, got, err)
		}
	}
}
func TestSessionMergeBaseBudget(t *testing.T) {
	hash := func(n uint32) (h plumbing.Hash) { binary.BigEndian.PutUint32(h[:], n); return }
	calls := 0
	load := func(h plumbing.Hash) (*object.Commit, error) {
		calls++
		c := new(object.Commit)
		if n := binary.BigEndian.Uint32(h[:]); n > 1 {
			c.ParentHashes = []plumbing.Hash{hash(n - 1)}
		}
		return c, nil
	}
	if got, err := sessionMergeBase(t.Context(), hash(4096), hash(2048), load); err != nil || got != hash(2048) || calls != 4096 {
		t.Fatal(got, err, calls)
	}
	calls = 0
	if _, err := sessionMergeBase(t.Context(), hash(4096), hash(4097), load); !errors.Is(err, ErrAncestryLimit) || calls != 4096 {
		t.Fatal(err, calls)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := sessionMergeBase(ctx, hash(1), hash(2), load); !errors.Is(err, context.Canceled) || calls != 4096 {
		t.Fatal(err, calls)
	}
}
