package metadb

import (
	"context"
	"io"
	"os"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
)

// SmartHTTP dispatches one admitted operation. The server and backend are
// used for signed creation recovery. The caller supplies a fresh base group.
func (a *Authority) SmartHTTP(ctx context.Context, op *gateway.Operation, server *gateway.Server, backend pb.Drive9GitBackendClient, pool *native.Pool, parent *os.File, base native.Group, limits gateway.ReadLimits) error {
	if a == nil || op == nil {
		return errState
	}
	route, err := gateway.ParseSmart(op.Start())
	if err != nil {
		return err
	}
	if route.Receive && !route.Discovery {
		return op.PushHTTP(ctx, a, pool, parent, base, limits)
	}
	return op.ReadHTTP(ctx, pool, parent, base, limits, func(active context.Context) (io.Closer, error) {
		return a.openSmartRead(active, op, server, backend)
	})
}

// SmartEndpoints constructs a private Smart HTTP gateway without listening.
// The caller owns the delegated parent until shutdown. newGroup must return
// a fresh group which allocates no resources until Start.
func (a *Authority) SmartEndpoints(t gateway.Transport, token, backend string, pool *native.Pool, parent *os.File, newGroup func() native.Group, limits gateway.ReadLimits, goGit bool) (*gateway.Endpoints, error) {
	if a == nil || a.Store == nil || a.db == nil || a.policy == nil || pool == nil || !pool.Ready() || newGroup == nil || !limits.SupportsSmartHTTP(pool.Reservation()) {
		return nil, errState
	}
	p, ok := a.policy.(pushPolicy)
	base, hasBase := p.Policy.(smartPolicy)
	if !ok || !hasBase || base.store != a.Store || p.store != a.Store {
		return nil, errState
	}
	if goGit {
		if parent != nil {
			return nil, errState
		}
	} else if err := native.CheckCgroupParent(parent); err != nil {
		return nil, err
	}
	return t.SmartEndpoints(token, a, backend, func(ctx context.Context, op *gateway.Operation, s *gateway.Server, b pb.Drive9GitBackendClient) error {
		if gateway.RepoCreate(op.Start()) {
			return a.createRepo(ctx, op, s, b)
		}
		if r, err := gateway.RESTSession(op.Start()); err == nil {
			if r.Pull() {
				return a.servePull(ctx, op, r, s, b)
			}
			if r.RefWrite() {
				return a.writeRef(ctx, op, r, s, b)
			}
			if r.ProtectionWrite() {
				return a.writeProtection(ctx, op, r, s, b)
			}
			return a.readREST(ctx, op, r)
		}
		if goGit {
			return op.GoHTTP(ctx, a, pool, newGroup(), limits, func(active context.Context) (io.Closer, error) {
				return a.openSmartRead(active, op, s, b)
			})
		}
		return a.SmartHTTP(ctx, op, s, b, pool, parent, newGroup(), limits)
	})
}
