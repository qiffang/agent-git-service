package gitstore

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
)

func TestSessionMergeBase(t *testing.T) {
	type H = plumbing.Hash
	root, a, b, c, d, e := H{1}, H{2}, H{3}, H{4}, H{5}, H{6}
	graph := map[H][]H{root: nil, a: {root}, b: {root}, c: {a, b}, d: {b, a}, e: nil, H{7}: {a, root}, H{8}: {b, root}, H{9}: {a, b, root}, H{10}: {a, root}}
	for _, tc := range []struct {
		left, right, want H
		err               error
	}{
		{a, b, root, nil}, {a, c, a, nil}, {c, b, b, nil}, {a, e, H{}, nil}, {c, d, H{}, ErrMultipleMergeBases}, {H{7}, H{10}, a, nil}, {H{8}, H{9}, b, nil}, {a, H{11}, H{}, plumbing.ErrObjectNotFound},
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
		n := binary.BigEndian.Uint32(h[:])
		c.Committer.When = time.Unix(int64(n), 0)
		if n > 1 {
			c.ParentHashes = []plumbing.Hash{hash(n - 1)}
		}
		return c, nil
	}
	if got, err := sessionMergeBase(t.Context(), hash(5000), hash(5001), load); err != nil || got != hash(5000) || calls != 2 {
		t.Fatal(got, err, calls)
	}
	calls = 0
	if got, err := sessionMergeBase(t.Context(), hash(4096), hash(1), load); err != nil || got != hash(1) || calls != 4096 {
		t.Fatal(got, err, calls)
	}
	calls = 0
	if _, err := sessionMergeBase(t.Context(), hash(4097), hash(1), load); !errors.Is(err, ErrAncestryLimit) || calls != 4096 {
		t.Fatal(err, calls)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := sessionMergeBase(ctx, hash(1), hash(2), load); !errors.Is(err, context.Canceled) || calls != 4096 {
		t.Fatal(err, calls)
	}
}

func TestSessionMergeBaseClockRollback(t *testing.T) {
	hash := func(n uint32) (h plumbing.Hash) { binary.BigEndian.PutUint32(h[:], n); return }
	for _, tc := range []struct {
		base, head uint32
		maxReads   int
	}{
		{5000, 5001, 2}, {5001, 5000, 2}, {5000, 5002, 6}, {5003, 5002, 8},
	} {
		reads := 0
		got, err := sessionMergeBase(t.Context(), hash(tc.base), hash(tc.head), func(h plumbing.Hash) (*object.Commit, error) {
			reads++
			n := binary.BigEndian.Uint32(h[:])
			parent := n - 1
			if n == 5003 {
				parent = 5000
			}
			c := &object.Commit{ParentHashes: []plumbing.Hash{hash(parent)}}
			c.Committer.When = time.Unix(int64(n), 0)
			if n == 5001 || n == 5002 {
				c.Committer.When = time.Unix(0, 0)
			}
			return c, nil
		})
		if err != nil || got != hash(5000) || reads > tc.maxReads {
			t.Errorf("%+v: ancestor %v, err %v, reads %d", tc, got, err, reads)
		}
	}
}
