package metadb

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"github.com/ngaut/agent-git-service/internal/gitstore"
)

type reservation struct {
	branch string
	id     int64
	op     string
	ready  bool
}

type discovery struct {
	a        *Authority
	server   *gateway.Server
	backend  pb.Drive9GitBackendClient
	start    *pb.SessionStart
	epoch    uint64
	route    gateway.SmartRequest
	k        scope
	current  reservation
	creating bool
	create   *createRequest
}

// OpenOwnerDiscovery is for create-authorized push discovery. The caller must
// close the returned session. An ambiguous bind leaves its reservation
// pending so the next authorized discovery can query the original result.
func (a *Authority) OpenOwnerDiscovery(ctx context.Context, op *gateway.Operation, s *gateway.Server, client pb.Drive9GitBackendClient) (*gitstore.RepoSession, error) {
	if a == nil || op == nil || s == nil || client == nil {
		return nil, errState
	}
	d := &discovery{a: a, server: s, backend: client}
	session, e := op.Repository(ctx, d, pb.RepoSlot_REPO_SLOT_PRIMARY)
	if e != nil {
		return nil, e
	}
	if d.creating {
		if e = d.transition(ctx, true); e != nil {
			return nil, errors.Join(e, session.Close())
		}
	}
	return session, nil
}

func (d *discovery) ResolveRepository(ctx context.Context, start *pb.SessionStart, epoch uint64, slot pb.RepoSlot) (*pb.BindRepoRequest, error) {
	route, e := gateway.OwnerDiscovery(start)
	if d.create != nil {
		e = gateway.CheckRepoCreate(start)
		if e != nil || !gateway.CanonicalRepoName(d.create.Name) || start.Principal.ScopedRepoName != "" && start.Principal.ScopedRepoName != d.create.Name {
			return nil, gateway.ErrDenied
		}
		route = gateway.SmartRequest{Space: start.Principal.Space, Repo: d.create.Name}
	}
	if e != nil || slot != pb.RepoSlot_REPO_SLOT_PRIMARY || d.start != nil {
		return nil, gateway.ErrDenied
	}
	d.route, d.start, d.epoch = route, start, epoch
	d.k = scope{start.Scope.TenantId, start.Scope.FsId}
	if e = d.reserve(ctx); e != nil {
		return nil, e
	}
	if !d.current.ready && !d.creating {
		outcome, e := d.server.RecoverCreation(ctx, d, d.backend)
		// An expired receipt is inconclusive. Rebind create-if-missing under
		// a fresh operation with the original repo ID and default branch.
		if errors.Is(e, gateway.ErrOperationExpired) {
			e = d.transitionBranch(ctx, false, d.current.branch)
		} else if e == nil {
			e = d.transition(ctx, outcome == pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED)
		}
		if e != nil {
			return nil, e
		}
	}
	b := &pb.BindRepoRequest{Slot: slot, Space: route.Space, RepoName: route.Repo, RepoId: strconv.FormatInt(d.current.id, 10), Mode: pb.AccessMode_ACCESS_MODE_READ_ONLY}
	if d.creating {
		b.CreateIfMissing = true
		b.OpId = d.current.op
		b.Mode = pb.AccessMode_ACCESS_MODE_READ_WRITE
		b.DefaultBranch = "refs/heads/" + d.current.branch
	} else if d.create != nil {
		if e = d.gated(ctx, d.checkExisting); e != nil {
			return nil, e
		}
		b.Mode = pb.AccessMode_ACCESS_MODE_READ_WRITE
	}
	return b, nil
}

func (d *discovery) PendingCreation(ctx context.Context) (*pb.QueryOperationResultRequest, error) {
	if e := d.a.Check(ctx, d.start, d.epoch); e != nil {
		return nil, e
	}
	return &pb.QueryOperationResultRequest{TenantId: d.k.tenant, FsId: d.k.fs, FsGeneration: d.start.Scope.FsGeneration, OpId: d.current.op}, nil
}

func (d *discovery) gated(ctx context.Context, fn func(context.Context, *sql.Tx) error) error {
	if e := d.a.Check(ctx, d.start, d.epoch); e != nil {
		return e
	}
	return d.a.run(ctx, d.k, func(ctx context.Context, tx *sql.Tx) error {
		v, e := readState(tx.QueryRowContext(ctx, lockGate, d.k.tenant, d.k.fs, shardFor(d.start.OpId)))
		if e != nil {
			return e
		}
		if v.deleted || v.generation != d.start.Scope.FsGeneration || uint64(v.epoch) != d.epoch || d.start.Limits.DeadlineUnixMs <= time.Now().UnixMilli() {
			return gateway.ErrDenied
		}
		return fn(ctx, tx)
	})
}

func (d *discovery) lookup(ctx context.Context, tx *sql.Tx) error {
	return d.current.load(ctx, tx, d.k, d.route, d.start.Scope.FsGeneration)
}

func (r *reservation) load(ctx context.Context, tx *sql.Tx, k scope, route gateway.SmartRequest, generation int64) error {
	var gen int64
	if e := tx.QueryRowContext(ctx, lookupRepo, k.tenant, k.fs, route.Space, route.Repo).Scan(&r.id, &r.op, &r.ready, &gen, &r.branch); e != nil {
		return e
	}
	op, e := gateway.CreationID(strings.TrimPrefix(r.op, "create:"))
	if !gateway.ValidShortBranch(r.branch) || gen != generation || r.id < 1 || e != nil || op != r.op {
		return errState
	}
	return nil
}

func (d *discovery) initialBranch() string {
	if d.create != nil {
		return d.create.DefaultBranch
	}
	return "main"
}

func (d *discovery) reserve(ctx context.Context) error {
	return d.gated(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if e := d.lookup(ctx, tx); !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		// Serialize only absent names. READ COMMITTED observes the winner
		// after waiting for the workspace counter.
		var next int64
		if e := tx.QueryRowContext(ctx, lockSequence, d.k.tenant, d.k.fs, "repo").Scan(&next); e != nil {
			return e
		}
		if e := d.lookup(ctx, tx); !errors.Is(e, sql.ErrNoRows) {
			if e == nil && d.current.id >= next {
				return errState
			}
			return e
		}
		if next < 1 || next == math.MaxInt64 {
			return errState
		}
		op, e := gateway.CreationID(d.start.OpId)
		if e != nil {
			return e
		}
		if e = exactlyOne(tx.ExecContext(ctx, incrementSequence, next+1, d.k.tenant, d.k.fs, "repo", next)); e != nil {
			return e
		}
		if e = exactlyOne(tx.ExecContext(ctx, insertRepo, d.k.tenant, d.k.fs, d.route.Space, d.route.Repo, d.start.Scope.FsGeneration, next, op, false, d.initialBranch())); e != nil {
			return e
		}
		d.current = reservation{id: next, op: op, branch: d.initialBranch()}
		d.creating = true
		return nil
	})
}

// Only the exact pending attempt can change state. A stale recovery
// loses the compare-and-swap and must not send another creation bind.
func (d *discovery) transition(ctx context.Context, committed bool) error {
	return d.transitionBranch(ctx, committed, d.initialBranch())
}

func (d *discovery) transitionBranch(ctx context.Context, committed bool, branch string) error {
	q := finishRepo
	values := []any{true}
	r := d.current
	if !committed {
		op, e := gateway.CreationID(d.start.OpId)
		if e != nil || op == r.op {
			return receive.ErrUnknown
		}
		q, values = retryRepo, []any{op, branch}
	}
	e := d.gated(ctx, func(ctx context.Context, tx *sql.Tx) error {
		args := append(values, d.k.tenant, d.k.fs, d.route.Space, d.route.Repo, d.start.Scope.FsGeneration, r.id, r.op, false)
		err := exactlyOne(tx.ExecContext(ctx, q, args...))
		if err != nil || !committed {
			return err
		}
		return d.registerRepository(ctx, tx)
	})
	if e == nil {
		d.creating = !committed
		d.current.ready = committed
		if !committed {
			d.current.op = values[0].(string)
			d.current.branch = branch
		}
	}
	return e
}

// ResolveRepository binds an existing Smart HTTP target only. Creating
// a missing name requires OpenOwnerDiscovery on a separate discovery GET.
func (a *Authority) ResolveRepository(ctx context.Context, start *pb.SessionStart, epoch uint64, slot pb.RepoSlot) (*pb.BindRepoRequest, error) {
	route, e := gateway.ParseSmart(start)
	if e != nil || a == nil || start.Scope == nil || slot != pb.RepoSlot_REPO_SLOT_PRIMARY {
		return nil, gateway.ErrDenied
	}
	write := route.Receive && !route.Discovery
	if write != (start.PushIntent != nil) || write && len(start.PushIntent.Refs) == 0 {
		return nil, gateway.ErrDenied
	}
	d := discovery{a: a, start: start, epoch: epoch, route: route, k: scope{start.Scope.TenantId, start.Scope.FsId}}
	e = d.gated(ctx, d.lookup)
	if errors.Is(e, sql.ErrNoRows) {
		return nil, gateway.ErrDenied
	}
	if e != nil {
		return nil, e
	}
	if !d.current.ready {
		return nil, gateway.ErrDenied
	}
	mode := pb.AccessMode_ACCESS_MODE_READ_ONLY
	if write {
		mode = pb.AccessMode_ACCESS_MODE_READ_WRITE
	}
	return &pb.BindRepoRequest{Slot: slot, Space: route.Space, RepoName: route.Repo, RepoId: strconv.FormatInt(d.current.id, 10), Mode: mode}, nil
}

// Only push discovery with create permission may reserve a name.
// Any failure in that path is final, including an unknown creation result.
func (a *Authority) openSmartRead(ctx context.Context, op *gateway.Operation, server *gateway.Server, backend pb.Drive9GitBackendClient) (*gitstore.RepoSession, error) {
	start := op.Start()
	route, err := gateway.ParseSmart(start)
	if err != nil || start.PushIntent != nil || route.Receive && !route.Discovery {
		return nil, gateway.ErrDenied
	}
	if _, err = gateway.OwnerDiscovery(start); err == nil {
		return a.OpenOwnerDiscovery(ctx, op, server, backend)
	}
	return op.Repository(ctx, a, pb.RepoSlot_REPO_SLOT_PRIMARY)
}
