package gitstore

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
)

var (
	ErrSessionMergeConflict = errors.New("conflicting tree changes")
	ErrSessionTreeLimit     = errors.New("merge tree entry limit exceeded")
)

type sessionTreeMerge struct {
	load    func(plumbing.Hash) (*object.Tree, error)
	entries int
	objects []encodedGitObject
}

// Keep encoded trees in memory until the entire merge is conflict-free.
// Zero marks a missing input or a removed subdirectory, never the root result.
func (m *sessionTreeMerge) merge(ctx context.Context, ancestor, ours, theirs plumbing.Hash, root bool) (plumbing.Hash, error) {
	var zero plumbing.Hash
	paths := make(map[string][3]object.TreeEntry)
	for i, h := range []plumbing.Hash{ancestor, ours, theirs} {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if h.IsZero() {
			continue
		}
		t, err := m.load(h)
		if err != nil {
			return zero, err
		}
		m.entries += len(t.Entries)
		if m.entries > 16384 {
			return zero, ErrSessionTreeLimit
		}
		for _, e := range t.Entries {
			p := paths[e.Name]
			if p[i].Name != "" || e.Name == "" || e.Name == "." || e.Name == ".." || strings.ContainsAny(e.Name, "/\x00") || e.Hash.IsZero() || e.Mode.IsMalformed() {
				return zero, ErrSession
			}
			p[i] = e
			paths[e.Name] = p
		}
	}
	var out object.Tree
	for _, name := range slices.Sorted(maps.Keys(paths)) {
		p := paths[name]
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		a, o, t := p[0], p[1], p[2]
		switch {
		case t == a || t == o:
		case o == a:
			o = t
		case o.Mode == filemode.Dir && t.Mode == filemode.Dir && (a.Name == "" || a.Mode == filemode.Dir):
			h, err := m.merge(ctx, a.Hash, o.Hash, t.Hash, false)
			if err != nil {
				return zero, err
			}
			if h.IsZero() {
				continue
			}
			o = object.TreeEntry{Name: name, Mode: filemode.Dir, Hash: h}
		default:
			return zero, ErrSessionMergeConflict
		}
		if o.Name != "" {
			out.Entries = append(out.Entries, o)
		}
	}
	if len(out.Entries) == 0 && !root {
		return zero, nil
	}
	sort.Sort(object.TreeEntrySorter(out.Entries))
	enc := new(plumbing.MemoryObject)
	if err := out.Encode(enc); err != nil {
		return zero, err
	}
	hash := enc.Hash()
	if hash != ours && hash != theirs && hash != ancestor {
		m.objects = append(m.objects, encodedGitObject{hash: hash, object: enc})
	}
	return hash, nil
}
