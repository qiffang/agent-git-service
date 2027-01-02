package gitstore

import (
	"context"
	"errors"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
)

var ErrNothingToMerge = errors.New("head is already merged")

var ErrMergeHeadNotFound = errors.New("merge head not found")

// MergePlan pins the trees and both parents while the caller checks policy.
type MergePlan struct {
	session                        *RepoSession
	base, head, ancestor           plumbing.Hash
	commonTree, baseTree, headTree plumbing.Hash
}

func (p MergePlan) UpToDate() bool { return p.ancestor == p.base }

func (s *RepoSession) PlanMerge(ctx context.Context, base, head plumbing.Hash) (MergePlan, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var zero MergePlan
	if s.closing.Load() || s.store == nil || base.IsZero() || head.IsZero() {
		return zero, ErrSession
	}
	b := s.store.bound
	if err := b.check(ctx, b.name, false); err != nil {
		return zero, err
	}
	repo, err := s.store.open(ctx, b.name)
	if err != nil {
		return zero, err
	}
	trees := map[plumbing.Hash]plumbing.Hash{}
	ancestor, err := sessionMergeBase(ctx, base, head, func(h plumbing.Hash) (*object.Commit, error) {
		c, e := repo.CommitObject(h)
		if h == head && errors.Is(e, plumbing.ErrObjectNotFound) {
			return nil, ErrMergeHeadNotFound
		}
		if e == nil {
			if c.TreeHash.IsZero() {
				return nil, ErrSession
			}
			trees[h] = c.TreeHash
		}
		return c, e
	})
	if err != nil {
		return zero, err
	}
	if ancestor == head {
		return zero, ErrNothingToMerge
	}
	return MergePlan{s, base, head, ancestor, trees[ancestor], trees[base], trees[head]}, nil
}

// PrepareMerge writes immutable objects on the bound stream. Publication
// remains separate so the caller can first persist the intended commit ID.
func (s *RepoSession) PrepareMerge(ctx context.Context, plan MergePlan, author object.Signature, message string) (plumbing.Hash, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var zero plumbing.Hash
	if s.closing.Load() || s.store == nil || plan.session != s {
		return zero, ErrSession
	}
	b := s.store.bound
	if err := b.check(ctx, b.name, true); err != nil {
		return zero, err
	}
	repo, err := s.store.open(ctx, b.name)
	if err != nil {
		return zero, err
	}
	m := sessionTreeMerge{load: repo.TreeObject}
	tree, err := m.merge(ctx, plan.commonTree, plan.baseTree, plan.headTree, true)
	if err != nil {
		return zero, err
	}
	commit := object.Commit{Author: author, Committer: author, ParentHashes: []plumbing.Hash{plan.base, plan.head}, Message: message, TreeHash: tree}
	enc := new(plumbing.MemoryObject)
	if err = commit.Encode(enc); err != nil {
		return zero, err
	}
	hash := enc.Hash()
	if err = s.store.persistGitObjects(ctx, b.name, append(m.objects, encodedGitObject{hash: hash, object: enc})); err != nil {
		return zero, err
	}
	if err = b.check(ctx, b.name, true); err != nil {
		return zero, err
	}
	return hash, nil
}
