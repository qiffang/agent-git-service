package metadb

import (
	"context"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
)

// A wakeup is only a hint. Poll even if the foreground writer crashed
// before it could signal. Run one pass at a time, including on slow RPCs.
func (s *Store) pollPolicies(ctx context.Context, interval time.Duration, pass func(context.Context)) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		case <-s.wakeCh:
		}
		if ctx.Err() != nil {
			return
		}
		pass(ctx)
	}
}

type policyCursor struct {
	next uint8
	last [64]wakeKey
}

func (c *policyCursor) scan(ctx context.Context, due func(context.Context, uint8, int64, wakeKey) ([]wakeKey, error), visit func(scope)) {
	for i := 0; i < 8 && ctx.Err() == nil; i++ {
		b := c.next
		c.next = (b + 1) % 64
		cur := c.last[b]
		keys, err := due(ctx, b, time.Now().UnixMilli(), cur)
		if err != nil {
			continue
		}
		for _, w := range keys {
			if ctx.Err() != nil {
				return
			}
			c.last[b] = w
			visit(w.scope)
		}
		if cur.tenant != "" && len(keys) < 32 && ctx.Err() == nil {
			c.last[b] = wakeKey{}
		}
	}
}

// RunPolicyWorker shares the signed backend client with foreground writes.
// The caller must wait for this loop to return before closing either pool.
func (s *Store) RunPolicyWorker(ctx context.Context, interval time.Duration, server *gateway.Server, backend pb.Drive9GitBackendClient) {
	var cursor policyCursor
	s.pollPolicies(ctx, interval, func(parent context.Context) {
		dispatch, cancel := context.WithTimeout(parent, 8*time.Second)
		defer cancel()
		cursor.scan(dispatch, s.dueWorkspaces, func(k scope) {
			jobs, err := s.duePolicies(dispatch, k, time.Now().UnixMilli())
			if err == nil {
				s.retryPolicies(parent, dispatch, jobs, server, backend)
			}
		})
	})
}

func (s *Store) retryPolicies(parent, dispatch context.Context, jobs []policyJob, server *gateway.Server, backend pb.Drive9GitBackendClient) {
	for _, j := range jobs {
		if dispatch.Err() != nil {
			return
		}
		result := j.coordinate(dispatch, server, backend)
		if parent.Err() != nil {
			return
		}
		// Preserve the outcome of the last RPC even at the dispatch deadline.
		save, cancel := context.WithTimeout(parent, 2*time.Second)
		_, err := s.finishPolicy(save, j, result)
		cancel()
		if err != nil || result == "pending" {
			return
		}
	}
}
