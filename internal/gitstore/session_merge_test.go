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
	plan, err := s.PlanMerge(ctx, base, head)
	if err != nil || !plan.UpToDate() {
		t.Fatal(err, plan)
	}
	otherSession, _ := newSession(t)
	if _, e := otherSession.PrepareMerge(ctx, plan, sig, "merge"); !errors.Is(e, ErrSession) {
		t.Fatal(e)
	}
	merge, err := s.PrepareMerge(ctx, plan, sig, "merge")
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
	if _, err = s.PlanMerge(ctx, head, base); !errors.Is(err, ErrNothingToMerge) {
		t.Fatal(err)
	}
	diverged, err := s.PlanMerge(ctx, other, head)
	if err != nil || diverged.UpToDate() {
		t.Fatal(err, diverged)
	}
	if _, err = s.PrepareMerge(ctx, diverged, sig, "merge"); !errors.Is(err, ErrSessionMergeConflict) {
		t.Fatal(err)
	}
	if got, err := s.HeadSHA(ctx, "main"); err != nil || got != base.String() || f.writes != 1 {
		t.Fatal(got, err, f.writes)
	}
	f.deny = true
	if _, err = s.PrepareMerge(ctx, plan, sig, "merge"); !errors.Is(err, ErrSession) {
		t.Fatal(err)
	}
}
