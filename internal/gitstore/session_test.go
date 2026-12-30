package gitstore

import (
	"context"
	"errors"
	"github.com/go-git/go-billy/v5"
	"github.com/go-git/go-billy/v5/memfs"
	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/storage/filesystem"
	"testing"
	"time"
)

type streamFixture struct {
	fs             billy.Filesystem
	repo           *git.Repository
	deny           bool
	writes, closes int
}

func (f *streamFixture) Filesystem() billy.Filesystem { return f.fs }
func (f *streamFixture) Check(ctx context.Context, write bool) error {
	if f.deny || f.closes != 0 {
		return ErrSession
	}
	return ctx.Err()
}
func (f *streamFixture) PublishRef(ctx context.Context, name string, old, next plumbing.Hash) error {
	if err := f.Check(ctx, true); err != nil {
		return err
	}
	f.writes++
	var before *plumbing.Reference
	if !old.IsZero() {
		before = plumbing.NewHashReference(plumbing.ReferenceName(name), old)
	}
	return f.repo.Storer.CheckAndSetReference(plumbing.NewHashReference(plumbing.ReferenceName(name), next), before)
}
func (f *streamFixture) Close() error { f.closes++; return nil }
func newSession(t *testing.T) (*RepoSession, *streamFixture) {
	t.Helper()
	f := &streamFixture{fs: memfs.New()}
	var err error
	f.repo, err = git.InitWithOptions(filesystem.NewStorage(f.fs, nil), nil, git.InitOptions{DefaultBranch: plumbing.NewBranchReferenceName("main")})
	if err != nil {
		t.Fatal(err)
	}
	session, err := BindRepository("org/demo", f)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { session.Close() })
	return session, f
}
func TestRepoSession(t *testing.T) {
	a, fa := newSession(t)
	b, fb := newSession(t)
	ctx := t.Context()
	if _, err := a.store.repoPath(ctx, "org/demo"); !errors.Is(err, ErrSession) {
		t.Fatal("host path")
	}
	if _, err := a.store.open(ctx, "org/other"); !errors.Is(err, ErrSession) {
		t.Fatal("wrong repository")
	}
	p, err := a.Prepare(ctx, "main", "one", []FileMutation{{Path: "file", Content: []byte("A")}}, time.Unix(123, 0))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.HeadSHA(ctx, "main"); !errors.Is(err, plumbing.ErrReferenceNotFound) {
		t.Fatal("premature publication", err)
	}
	if err = b.Publish(ctx, "main", p); !errors.Is(err, ErrSession) || fb.writes != 0 {
		t.Fatal("cross-session publication")
	}
	if err = a.Publish(ctx, "other", p); !errors.Is(err, ErrSession) || fa.writes != 0 {
		t.Fatal("cross-branch publication")
	}
	if err = a.Publish(ctx, "main", p); err != nil {
		t.Fatal(err)
	}
	if sha, err := a.HeadSHA(ctx, "main"); err != nil || sha != p.SHA {
		t.Fatal(sha, err)
	}
	if _, err = b.HeadSHA(ctx, "main"); !errors.Is(err, plumbing.ErrReferenceNotFound) {
		t.Fatal("cross-session read", err)
	}
	fa.deny = true
	if _, err = a.HeadSHA(ctx, "main"); !errors.Is(err, ErrSession) {
		t.Fatal("read after revoke")
	}
	if err = a.Publish(ctx, "main", p); !errors.Is(err, ErrSession) || fa.writes != 1 {
		t.Fatal("publish after revoke")
	}
	a.Close()
	a.Close()
	if _, err = a.HeadSHA(ctx, "main"); !errors.Is(err, ErrSession) || fa.closes != 1 {
		t.Fatal("closed session")
	}
}

type blockedStream struct {
	*streamFixture
	started, closed chan struct{}
}

func (s *blockedStream) Check(context.Context, bool) error {
	close(s.started)
	<-s.closed
	return ErrSession
}
func (s *blockedStream) Close() error { close(s.closed); return nil }
func TestRepoSessionInterrupt(t *testing.T) {
	s := &blockedStream{&streamFixture{fs: memfs.New()}, make(chan struct{}), make(chan struct{})}
	repo, err := BindRepository("org/demo", s)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 2)
	go func() { _, err := repo.HeadSHA(t.Context(), "main"); done <- err }()
	<-s.started
	go func() { done <- repo.Close() }()
	for range 2 {
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, ErrSession) {
				t.Fatal(err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("blocked close")
		}
	}
}

func TestInvalidRepoSession(t *testing.T) {
	for _, name := range []string{"", "../repo", "org/../other", "org/"} {
		if _, err := BindRepository(name, &streamFixture{fs: memfs.New()}); err != ErrSession {
			t.Fatal(name)
		}
	}
	for _, s := range []RepositoryStream{nil, &streamFixture{}} {
		if _, err := BindRepository("org/demo", s); err != ErrSession {
			t.Fatal("missing filesystem")
		}
	}
	r, f := newSession(t)
	if _, e := r.HeadSHA(t.Context(), "../x"); e != ErrSession {
		t.Fatal(e)
	}
	if _, e := r.Prepare(t.Context(), "../x", "", nil, time.Time{}); e != ErrSession {
		t.Fatal(e)
	}
	f.deny = true
	if _, e := r.Prepare(t.Context(), "main", "", nil, time.Time{}); e != ErrSession {
		t.Fatal(e)
	}
}
