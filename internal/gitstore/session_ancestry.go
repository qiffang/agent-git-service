package gitstore

import (
	"context"
	"errors"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
)

var ErrAncestryLimit = errors.New("commit traversal limit exceeded")

// FastForward verifies the target commit even for creation or a no-op.
// A zero current hash denotes a new branch.
func (s *RepoSession) FastForward(ctx context.Context, current, target plumbing.Hash) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing.Load() || s.store == nil || target.IsZero() {
		return false, ErrSession
	}
	b := s.store.bound
	repo, err := s.store.open(ctx, b.name)
	if err != nil {
		return false, err
	}
	ff, err := checkAncestry(ctx, current, target, repo.CommitObject)
	if err != nil {
		return false, err
	}
	if err = b.check(ctx, b.name, false); err != nil {
		return false, err
	}
	return ff, nil
}

func checkAncestry(ctx context.Context, current, target plumbing.Hash, load func(plumbing.Hash) (*object.Commit, error)) (bool, error) {
	const limit = 4096
	queue := []plumbing.Hash{target}
	seen := map[plumbing.Hash]bool{target: true}
	truncated := false
	for i := 0; i < len(queue); i++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		h := queue[i]
		commit, err := load(h)
		if err != nil {
			return false, err
		}
		if current.IsZero() || h == current {
			return true, nil
		}
		for _, p := range commit.ParentHashes {
			if seen[p] {
				continue
			}
			if len(seen) == limit {
				truncated = true
				break
			}
			seen[p] = true
			queue = append(queue, p)
		}
	}
	if truncated {
		return false, ErrAncestryLimit
	}
	return false, nil
}
