package gitstore

import (
	"errors"
	"fmt"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
)

func TestSessionMergeTree(t *testing.T) {
	type H = plumbing.Hash
	type E = object.TreeEntry
	file := func(name string, id byte) E { return E{Name: name, Hash: H{id}, Mode: filemode.Regular} }
	dir := func(id byte) E { return E{Name: "dir", Hash: H{id}, Mode: filemode.Dir} }
	a, b, c := file("a", 10), file("b", 11), file("a", 12)
	data := map[H][]E{{1}: {dir(4)}, {2}: {dir(5)}, {3}: {dir(6)}, {4}: {a}, {5}: {c}, {6}: {a, b}, {7}: {}, {8}: {b}, {9}: {file("a", 13)}, {10}: {dir(7)}, {11}: {dir(8)}, {12}: {a, b}, {13}: {dir(12)}, {14}: {file("dir", 11)}}
	m := sessionTreeMerge{load: func(h H) (*object.Tree, error) {
		es, ok := data[h]
		if !ok {
			return nil, plumbing.ErrObjectNotFound
		}
		return &object.Tree{Entries: es}, nil
	}}
	got, err := m.merge(t.Context(), H{1}, H{2}, H{3}, true)
	if err != nil || len(m.objects) != 2 || got != m.objects[1].hash {
		t.Fatal(got, err)
	}
	var tree object.Tree
	if err = tree.Decode(m.objects[0].object); err != nil || len(tree.Entries) != 2 || tree.Entries[0] != c || tree.Entries[1] != b {
		t.Fatal(err, tree.Entries)
	}
	for _, tc := range []struct {
		a, o, h H
		want    error
	}{
		{H{4}, H{5}, H{9}, ErrSessionMergeConflict}, {H{4}, H{5}, H{7}, ErrSessionMergeConflict}, {H{}, H{14}, H{2}, ErrSessionMergeConflict}, {H{}, H{1}, H{99}, plumbing.ErrObjectNotFound},
	} {
		if _, err = m.merge(t.Context(), tc.a, tc.o, tc.h, true); !errors.Is(err, tc.want) {
			t.Fatal(tc, err)
		}
	}
	// Each side deletes the file the other side left unchanged.
	got, err = m.merge(t.Context(), H{13}, H{1}, H{11}, true)
	if err != nil || got != plumbing.ComputeHash(plumbing.TreeObject, nil) {
		t.Fatal(got, err)
	}
}
func TestSessionMergeTreeBudget(t *testing.T) {
	tree := &object.Tree{}
	for i := 0; i < 16384; i++ {
		tree.Entries = append(tree.Entries, object.TreeEntry{Name: fmt.Sprint(i), Mode: filemode.Regular, Hash: plumbing.Hash{1}})
	}
	m := sessionTreeMerge{load: func(plumbing.Hash) (*object.Tree, error) { return tree, nil }}
	if _, err := m.merge(t.Context(), plumbing.ZeroHash, plumbing.Hash{1}, plumbing.ZeroHash, true); err != nil {
		t.Fatal(err)
	}
	tree.Entries = tree.Entries[:1]
	if _, err := m.merge(t.Context(), plumbing.ZeroHash, plumbing.Hash{1}, plumbing.ZeroHash, true); !errors.Is(err, ErrSessionTreeLimit) {
		t.Fatal(err)
	}
}
