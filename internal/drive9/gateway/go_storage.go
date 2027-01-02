package gateway

import (
	"context"
	"io"
	"os"
	"strings"

	"github.com/go-git/go-billy/v5"
	"github.com/go-git/go-git/v5/plumbing/cache"
	"github.com/go-git/go-git/v5/storage/filesystem"
)

const (
	maxPackEntries = 512
	maxIndexBytes  = 8 << 20
)

type pagedFS interface {
	billy.Filesystem
	VisitDir(string, func(os.FileInfo) error) error
}

type packFS struct {
	pagedFS
	ctx            context.Context
	indexBytesLeft int64
	packBytesLeft  int64
	inflatedLeft   int64
	checked        map[string]bool
}

func goStorage(ctx context.Context, fs pagedFS) *filesystem.Storage {
	// Zero disables lazy reads. Use the smallest positive threshold so
	// uploadObjects checks the loose header before decoding the payload.
	return filesystem.NewStorageWithOptions(&packFS{
		pagedFS: fs, ctx: ctx, indexBytesLeft: maxIndexBytes,
		packBytesLeft: 64 << 20, inflatedLeft: 64 << 20, checked: make(map[string]bool),
	}, cache.NewObjectLRUDefault(),
		filesystem.Options{LargeObjectThreshold: 1})
}

// go-git collects the pack directory and decodes all its indexes on the
// first packed lookup. Bound the listing while it is still paginated.
func (f *packFS) ReadDir(name string) ([]os.FileInfo, error) {
	if name != "objects/pack" {
		return f.pagedFS.ReadDir(name)
	}
	var files []os.FileInfo
	err := f.VisitDir(name, func(info os.FileInfo) error {
		if len(files) >= maxPackEntries {
			return ErrProtocol
		}
		files = append(files, info)
		return nil
	})
	return files, err
}

func (f *packFS) Open(name string) (billy.File, error) {
	pack := strings.HasSuffix(name, ".pack")
	if !strings.HasPrefix(name, "objects/pack/") || (!pack && !strings.HasSuffix(name, ".idx")) || f.checked[name] {
		return f.pagedFS.Open(name)
	}
	info, err := f.Stat(name)
	if err != nil {
		return nil, err
	}
	left := &f.indexBytesLeft
	if pack {
		left = &f.packBytesLeft
	}
	if info.Size() < 0 || info.Size() > *left {
		return nil, ErrProtocol
	}
	*left -= info.Size()
	file, err := f.pagedFS.Open(name)
	if err != nil {
		return nil, err
	}
	if !pack {
		return indexFile{file, info}, nil
	}
	// go-git inflates delta instructions while resolving sizes, before
	// returning even a lazy object. Check each immutable pack once per
	// request, without changing the file offset used by go-git.
	if err := scanPack(f.ctx, io.NewSectionReader(file, 0, info.Size()), info.Size(), &f.inflatedLeft); err != nil {
		_ = file.Close()
		return nil, err
	}
	f.checked[name] = true
	return file, nil
}

// go-git's idx decoder checks the fanout against the file length before
// allocating only when the file exposes Stat. billy.File alone does not.
type indexFile struct {
	billy.File
	info os.FileInfo
}

func (f indexFile) Stat() (os.FileInfo, error) { return f.info, nil }
