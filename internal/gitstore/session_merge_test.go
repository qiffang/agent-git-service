package gitstore

import (
	"errors"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
)

func TestSessionMergePrepare(t *testing.T) {
	s, f := newSession(t)
	ctx := t.Context()
	sig := object.Signature{Name: "alice", Email: "alice@users.noreply.drive9.local", When: time.Unix(123, 0).UTC()}
	prepare := func(data string) plumbing.Hash {
		p, err := s.store.PrepareCommitFilesAt(ctx, "org/demo", "main", "data", []FileMutation{{Path: "file", Content: []byte(data)}}, sig.When)
		if err != nil {
			t.Fatal(err)
		}
		return p.commitHash
	}
	base := prepare("base")
	if err := f.PublishRef(ctx, "refs/heads/main", plumbing.ZeroHash, base); err != nil {
		t.Fatal(err)
	}
	head := prepare("head")
	other := prepare("other")
	merge, err := s.PrepareMerge(ctx, base, head, sig, "merge")
	if err != nil {
		t.Fatal(err)
	}
	repo, err := s.store.open(ctx, "org/demo")
	if err != nil {
		t.Fatal(err)
	}
	c, err := repo.CommitObject(merge)
	if err != nil {
		t.Fatal(err)
	}
	h, err := repo.CommitObject(head)
	if err != nil || c.TreeHash != h.TreeHash || len(c.ParentHashes) != 2 || c.ParentHashes[0] != base || c.ParentHashes[1] != head || c.Author.Name != sig.Name || c.Committer.Email != sig.Email || c.Message != "merge" {
		t.Fatal(c, err)
	}
	if _, err = s.PrepareMerge(ctx, head, base, sig, "merge"); !errors.Is(err, ErrNothingToMerge) {
		t.Fatal(err)
	}
	if _, err = s.PrepareMerge(ctx, other, head, sig, "merge"); !errors.Is(err, ErrSessionMergeConflict) {
		t.Fatal(err)
	}
	if got, err := s.HeadSHA(ctx, "main"); err != nil || got != base.String() || f.writes != 1 {
		t.Fatal(got, err, f.writes)
	}
	f.deny = true
	if _, err = s.PrepareMerge(ctx, base, head, sig, "merge"); !errors.Is(err, ErrSession) {
		t.Fatal(err)
	}
}
