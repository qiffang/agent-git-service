package gateway

import (
	"context"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp"
	"github.com/go-git/go-git/v5/plumbing/storer"
)

// Walk commits by generation so merges and multiple tips use the shortest
// distance to any requested tip. Do not walk past a shallow boundary.
func uploadObjects(ctx context.Context, store storer.EncodedObjectStorer, req *packp.UploadPackRequest, depth int, sendPack bool) ([]plumbing.Hash, packp.ShallowUpdate, error) {
	var update packp.ShallowUpdate
	old := map[plumbing.Hash]bool{}
	for _, h := range req.Shallows {
		old[h] = true
	}
	seen := map[plumbing.Hash]bool{}
	if depth == 0 {
		for _, h := range req.Haves {
			seen[h] = true
		}
	}
	var ids, roots []plumbing.Hash
	budget := int64(64 << 20)
	load := func(h plumbing.Hash) (object.Object, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		item, err := store.EncodedObject(plumbing.AnyObject, h)
		if err != nil {
			return nil, err
		}
		if item.Size() < 0 || item.Size() > budget {
			return nil, ErrProtocol
		}
		budget -= item.Size()
		return object.DecodeObject(store, item)
	}
	layer := append([]plumbing.Hash(nil), req.Wants...)
	for n := 1; len(layer) > 0; n++ {
		var next []plumbing.Hash
		for i := 0; i < len(layer); i++ {
			if err := ctx.Err(); err != nil {
				return nil, update, err
			}
			h := layer[i]
			if seen[h] {
				continue
			}
			if len(seen) >= 4096 {
				return nil, update, ErrProtocol
			}
			seen[h] = true
			obj, err := load(h)
			if err != nil {
				return nil, update, err
			}
			switch o := obj.(type) {
			case *object.Tag:
				layer = append(layer, o.Target)
			case *object.Commit:
				roots = append(roots, o.TreeHash)
				if n == depth && len(o.ParentHashes) > 0 {
					if !old[h] {
						update.Shallows = append(update.Shallows, h)
					}
				} else {
					if old[h] {
						if depth == 0 {
							break
						}
						update.Unshallows = append(update.Unshallows, h)
					}
					if len(next)+len(o.ParentHashes) > 8192 {
						return nil, update, ErrProtocol
					}
					next = append(next, o.ParentHashes...)
				}
			default:
				delete(seen, h)
				roots = append(roots, h)
				continue
			}
			ids = append(ids, h)
		}
		layer = next
	}
	if !sendPack {
		return nil, update, nil
	}
	// Walk only the trees selected above. A gitlink names a different
	// repository, so never follow it. Bound queued entries as well as bytes.
	for i := 0; i < len(roots); i++ {
		h := roots[i]
		if seen[h] {
			continue
		}
		seen[h] = true
		obj, err := load(h)
		if err != nil {
			return nil, update, err
		}
		switch o := obj.(type) {
		case *object.Tree:
			for _, entry := range o.Entries {
				if entry.Mode == filemode.Submodule || seen[entry.Hash] {
					continue
				}
				if len(roots) >= 65536 {
					return nil, update, ErrProtocol
				}
				roots = append(roots, entry.Hash)
			}
		case *object.Blob:
		default:
			return nil, update, ErrProtocol
		}
		ids = append(ids, h)
	}
	return ids, update, nil
}
