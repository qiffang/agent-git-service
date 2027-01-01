package gitstore

import (
	"container/heap"
	"context"
	"errors"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
)

var ErrMultipleMergeBases = errors.New("multiple merge bases")

type mergeNode struct {
	hash    plumbing.Hash
	parents []plumbing.Hash
	when    int64
	order   int
	mask    int
	queued  bool
}

type mergeQueue []*mergeNode

func (q mergeQueue) Len() int { return len(q) }
func (q mergeQueue) Less(i, j int) bool {
	if q[i].when == q[j].when {
		return q[i].order < q[j].order
	}
	return q[i].when > q[j].when
}
func (q mergeQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *mergeQueue) Push(x any)   { *q = append(*q, x.(*mergeNode)) }
func (q *mergeQueue) Pop() any {
	n := len(*q) - 1
	x := (*q)[n]
	*q = (*q)[:n]
	return x
}

// Dates only order the walk. Reachability determines the answer even with
// skewed clocks. A common node's parents cannot be lowest common ancestors.
func sessionMergeBase(ctx context.Context, base, head plumbing.Hash, load func(plumbing.Hash) (*object.Commit, error)) (plumbing.Hash, error) {
	const (
		left   = 1
		right  = 2
		common = left | right
		stale  = common | 4
	)
	nodes := make(map[plumbing.Hash]*mergeNode)
	candidates := make(map[plumbing.Hash]bool)
	var queue mergeQueue
	// Number of queued commits reachable from just one tip.
	singles := 0
	mark := func(h plumbing.Hash, mask int) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := nodes[h]
		if n == nil {
			if len(nodes) >= 4096 {
				return ErrAncestryLimit
			}
			c, err := load(h)
			if err != nil {
				return err
			}
			n = &mergeNode{hash: h, parents: c.ParentHashes, when: c.Committer.When.Unix(), order: len(nodes)}
			nodes[h] = n
		}
		if n.mask|mask == n.mask {
			return nil
		}
		if n.queued && n.mask < common {
			singles--
		}
		n.mask |= mask
		switch n.mask {
		case common:
			candidates[h] = true
		case stale:
			delete(candidates, h)
		default:
			singles++
		}
		if !n.queued {
			n.queued = true
			heap.Push(&queue, n)
		}
		return nil
	}
	if err := mark(base, left); err != nil {
		return plumbing.ZeroHash, err
	}
	if err := mark(head, right); err != nil {
		return plumbing.ZeroHash, err
	}
	// Only walk beyond a common frontier to disambiguate competing bases.
	for queue.Len() > 0 && (singles > 0 || len(candidates) > 1) {
		n := heap.Pop(&queue).(*mergeNode)
		n.queued = false
		mask := n.mask
		if mask < common {
			singles--
		} else {
			mask = stale
		}
		for _, p := range n.parents {
			if err := mark(p, mask); err != nil {
				return plumbing.ZeroHash, err
			}
		}
	}
	if len(candidates) > 1 {
		return plumbing.ZeroHash, ErrMultipleMergeBases
	}
	for h := range candidates {
		return h, nil
	}
	return plumbing.ZeroHash, nil
}
