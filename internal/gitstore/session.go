package gitstore

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-git/go-billy/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/cache"
	"github.com/go-git/go-git/v5/storage/filesystem"
)

var ErrSession = errors.New("repository session unavailable")

// RepositoryStream is created by trusted ingress for one immutable repository.
// Every operation (including file handles) enforces expiry on the server.
// Object writes must be immutable and acknowledged before PublishRef.
type RepositoryStream interface {
	Filesystem() billy.Filesystem
	Check(context.Context, bool) error
	PublishRef(ctx context.Context, ref string, old, new plumbing.Hash) error
	Close() error
}

// RepoSession deliberately does not embed Store: standalone functions that
// launch host Git or accept caller-selected paths must not be reachable.
type RepoSession struct {
	mu        sync.Mutex
	store     *Store
	closing   atomic.Bool
	closeOnce sync.Once
	stream    RepositoryStream
	closeErr  error
}

func BindRepository(fullName string, stream RepositoryStream) (*RepoSession, error) {
	if validateFullName(fullName) != nil || stream == nil {
		return nil, ErrSession
	}
	fs := stream.Filesystem()
	if fs == nil {
		return nil, ErrSession
	}
	return &RepoSession{stream: stream, store: &Store{bound: &binding{name: fullName, stream: stream, fs: fs}}}, nil
}

type binding struct {
	name   string
	stream RepositoryStream
	fs     billy.Filesystem
}

func (b *binding) check(ctx context.Context, name string, write bool) error {
	if b.name != name {
		return ErrSession
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return b.stream.Check(ctx, write)
}

func (b *binding) storage() *filesystem.Storage {
	return filesystem.NewStorage(b.fs, cache.NewObjectLRUDefault())
}

// Close interrupts blocked stream calls before waiting for the session lock.
// RepositoryStream.Close must be safe to call concurrently with file I/O.
func (s *RepoSession) Close() error {
	s.closeOnce.Do(func() {
		s.closing.Store(true)
		if s.stream != nil {
			s.closeErr = s.stream.Close()
		}
		s.mu.Lock()
		s.store = nil
		s.mu.Unlock()
	})
	return s.closeErr
}

const MaxScannedBranchEntries = 4096

var ErrBranchLimit = errors.New("branch traversal limit exceeded")

// Drive9 rejects packed refs at bind time. Walk loose heads only, since
// go-git IterReferences eagerly opens every ref, including tags.
func (s *RepoSession) BranchNames(ctx context.Context) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing.Load() || s.store == nil {
		return nil, ErrSession
	}
	b := s.store.bound
	if err := b.check(ctx, b.name, false); err != nil {
		return nil, err
	}
	var names []string
	var scanned int
	var walk func(string, int) error
	walk = func(dir string, depth int) error {
		if depth > 16 {
			return ErrBranchLimit
		}
		return visitDir(b.fs, dir, func(entry os.FileInfo) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			scanned++
			if scanned > MaxScannedBranchEntries {
				return ErrBranchLimit
			}
			ref := dir + "/" + entry.Name()
			if entry.IsDir() {
				return walk(ref, depth+1)
			}
			if !entry.Mode().IsRegular() || plumbing.ReferenceName(ref).Validate() != nil {
				return ErrSession
			}
			names = append(names, strings.TrimPrefix(ref, "refs/heads/"))
			return nil
		})
	}
	if err := walk("refs/heads", 0); err != nil {
		return nil, err
	}
	if err := b.check(ctx, b.name, false); err != nil {
		return nil, err
	}
	return names, nil
}

func visitDir(fs billy.Filesystem, dir string, visit func(os.FileInfo) error) error {
	if paged, ok := fs.(interface {
		VisitDir(string, func(os.FileInfo) error) error
	}); ok {
		return paged.VisitDir(dir, visit)
	}
	entries, err := fs.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := visit(entry); err != nil {
			return err
		}
	}
	return nil
}

func (s *RepoSession) HeadSHA(ctx context.Context, branch string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing.Load() || s.store == nil || plumbing.NewBranchReferenceName(branch).Validate() != nil {
		return "", ErrSession
	}
	b := s.store.bound
	sha, err := s.store.HeadSHA(ctx, b.name, branch)
	if err != nil {
		return "", err
	}
	if err = b.check(ctx, b.name, false); err != nil {
		return "", err
	}
	return sha, nil
}

// Prepare writes immutable objects but leaves publication to the caller so
// it can durably record the intent before advancing a branch.
func (s *RepoSession) Prepare(ctx context.Context, branch, message string, changes []FileMutation, at time.Time) (PreparedCommit, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing.Load() || s.store == nil || plumbing.NewBranchReferenceName(branch).Validate() != nil {
		return PreparedCommit{}, ErrSession
	}
	b := s.store.bound
	if err := b.check(ctx, b.name, true); err != nil {
		return PreparedCommit{}, err
	}
	p, err := s.store.PrepareCommitFilesAt(ctx, b.name, branch, message, changes, at)
	if err != nil {
		return PreparedCommit{}, err
	}
	if err = b.check(ctx, b.name, true); err != nil {
		return PreparedCommit{}, err
	}
	return p, nil
}

func (s *RepoSession) Publish(ctx context.Context, branch string, p PreparedCommit) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing.Load() || s.store == nil || plumbing.NewBranchReferenceName(branch).Validate() != nil {
		return ErrSession
	}
	b := s.store.bound
	if _, ok := p.trustedFor(s.store, b.name+"\x00"+branch); !ok {
		return ErrSession
	}
	if err := b.check(ctx, b.name, true); err != nil {
		return err
	}
	return b.stream.PublishRef(ctx, plumbing.NewBranchReferenceName(branch).String(), p.parentHash, p.commitHash)
}
