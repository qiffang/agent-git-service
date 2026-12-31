package gitstore

import (
	"context"
	"errors"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
)

var ErrMultipleMergeBases = errors.New("multiple merge bases")

// sessionMergeBase returns the unique lowest common ancestor, or zero for
// unrelated histories. Both walks share the same budget and object cache.
func sessionMergeBase(ctx context.Context, base, head plumbing.Hash, load func(plumbing.Hash) (*object.Commit, error)) (plumbing.Hash, error) {
	const limit = 4096
	parents := make(map[plumbing.Hash][]plumbing.Hash)
	sides := make(map[plumbing.Hash]int)
	for i, tip := range []plumbing.Hash{base, head} {
		side := 1 << i
		queue := []plumbing.Hash{tip}
		sides[tip] |= side
		if len(sides) > limit {
			return plumbing.ZeroHash, ErrAncestryLimit
		}
		for n := 0; n < len(queue); n++ {
			if err := ctx.Err(); err != nil {
				return plumbing.ZeroHash, err
			}
			h := queue[n]
			if _, ok := parents[h]; !ok {
				c, err := load(h)
				if err != nil {
					return plumbing.ZeroHash, err
				}
				parents[h] = c.ParentHashes
			}
			for _, p := range parents[h] {
				if sides[p]&side != 0 {
					continue
				}
				sides[p] |= side
				if len(sides) > limit {
					return plumbing.ZeroHash, ErrAncestryLimit
				}
				queue = append(queue, p)
			}
		}
	}
	// Every ancestor of a common commit is common, so removing its
	// immediate parents for every such commit removes all higher ancestors.
	higher := make(map[plumbing.Hash]bool)
	for h, mask := range sides {
		if mask == 3 {
			for _, p := range parents[h] {
				higher[p] = true
			}
		}
	}
	var result plumbing.Hash
	for h, mask := range sides {
		if mask != 3 || higher[h] {
			continue
		}
		if !result.IsZero() {
			return plumbing.ZeroHash, ErrMultipleMergeBases
		}
		result = h
	}
	return result, nil
}
