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

func TestSessionFastForward(t *testing.T) {
	s, f := newSession(t)
	ctx := t.Context()
	p, err := s.store.PrepareCommitFilesAt(ctx, "org/demo", "main", "one", []FileMutation{{Path: "f", Content: []byte("x")}}, time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	if err = f.PublishRef(ctx, "refs/heads/main", p.parentHash, p.commitHash); err != nil {
		t.Fatal(err)
	}
	q, err := s.store.PrepareCommitFilesAt(ctx, "org/demo", "main", "two", []FileMutation{{Path: "f", Content: []byte("y")}}, time.Unix(2, 0))
	if err != nil {
		t.Fatal(err)
	}
	a, b := p.commitHash, q.commitHash
	for _, tc := range []struct {
		current, target plumbing.Hash
		want            bool
	}{
		{plumbing.ZeroHash, a, true}, {a, a, true}, {a, b, true}, {b, a, false},
	} {
		if ok, err := s.FastForward(ctx, tc.current, tc.target); err != nil || ok != tc.want {
			t.Fatal(tc, ok, err)
		}
	}
	commit, err := object.GetCommit(s.store.bound.storage(), a)
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []plumbing.Hash{commit.TreeHash, {1}} {
		if ok, err := s.FastForward(ctx, bad, bad); ok || !errors.Is(err, plumbing.ErrObjectNotFound) {
			t.Fatal(ok, err)
		}
	}
	f.deny = true
	if ok, err := s.FastForward(ctx, a, b); ok || !errors.Is(err, ErrSession) {
		t.Fatal(ok, err)
	}
}

func TestAncestryBudget(t *testing.T) {
	hash := func(n uint32) (h plumbing.Hash) { binary.BigEndian.PutUint32(h[:], n); return }
	calls := 0
	load := func(h plumbing.Hash) (*object.Commit, error) {
		calls++
		n := binary.BigEndian.Uint32(h[:])
		return &object.Commit{ParentHashes: []plumbing.Hash{h, hash(n + 1), hash(n + 1)}}, nil
	}
	if ok, err := checkAncestry(t.Context(), hash(4096), hash(1), load); err != nil || !ok || calls != 4096 {
		t.Fatal(ok, err, calls)
	}
	calls = 0
	if ok, err := checkAncestry(t.Context(), hash(4097), hash(1), load); !errors.Is(err, ErrAncestryLimit) || ok || calls != 4096 {
		t.Fatal(ok, err, calls)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := checkAncestry(ctx, hash(1), hash(1), load); !errors.Is(err, context.Canceled) || calls != 4096 {
		t.Fatal(err)
	}
}

func TestAncestryBreadthFirst(t *testing.T) {
	root, left, right, deep := plumbing.Hash{1}, plumbing.Hash{2}, plumbing.Hash{3}, plumbing.Hash{4}
	graph := map[plumbing.Hash][]plumbing.Hash{root: {left, right}, left: {deep}}
	var visited []plumbing.Hash
	ok, err := checkAncestry(t.Context(), right, root, func(h plumbing.Hash) (*object.Commit, error) {
		visited = append(visited, h)
		return &object.Commit{ParentHashes: graph[h]}, nil
	})
	if err != nil || !ok || len(visited) != 3 || visited[2] != right {
		t.Fatal(visited, ok, err)
	}
}
