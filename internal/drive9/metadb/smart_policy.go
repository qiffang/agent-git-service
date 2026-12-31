package metadb

import (
	"context"
	"database/sql"
	"errors"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
)

// SmartAuthority combines local repository access with per-ref push rules.
// Drive9 owns the live credential check and coordinated epoch changes.
func (s *Store) SmartAuthority() (*Authority, error) {
	return s.WithPushPolicy(smartPolicy{s})
}

type smartPolicy struct{ store *Store }

func (p smartPolicy) AuthorizeEnrollment(ctx context.Context, s *pb.SessionStart, route gateway.SmartRequest, epoch uint64) error {
	r, err := enrollmentRoute(s)
	if err != nil || r != route {
		return gateway.ErrDenied
	}
	return p.check(ctx, s, 0, epoch)
}

func (p smartPolicy) Authorize(ctx context.Context, s *pb.SessionStart, uid int64, epoch uint64) error {
	if uid < 0 || uid == 0 && !isList(s) {
		return gateway.ErrDenied
	}
	return p.check(ctx, s, uid, epoch)
}

// Only enrollment enters with no assigned user.
func (p smartPolicy) check(ctx context.Context, s *pb.SessionStart, uid int64, epoch uint64) error {
	sub, err := gateway.ForegroundSubject(s)
	if err != nil {
		return gateway.ErrDenied
	}
	r, err := gateway.ParseSmart(s)
	var rest gateway.RESTRequest
	if gateway.RepoCreate(s) {
		r, err = enrollmentRoute(s)
	} else if err != nil {
		rest, err = gateway.RESTSession(s)
		r = gateway.SmartRequest{Space: s.Principal.Space, Repo: rest.Repo}
	}
	if err != nil || epoch == 0 || s.GetLimits().GetDeadlineUnixMs() <= time.Now().UnixMilli() {
		return gateway.ErrDenied
	}
	if r.Receive && !r.Discovery {
		if len(s.GetPushIntent().GetRefs()) == 0 {
			return gateway.ErrDenied
		}
	} else if s.PushIntent != nil {
		return gateway.ErrDenied
	}
	k := scope{sub.TenantID, sub.FSID}
	return p.store.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		q := policyRead{tx: tx, k: k}
		v, e := readState(q.row(ctx, lockGate, shardFor(s.OpId)))
		if e != nil {
			return e
		}
		if v.deleted || v.generation != s.Scope.FsGeneration || uint64(v.epoch) != epoch || s.Limits.DeadlineUnixMs <= time.Now().UnixMilli() {
			return gateway.ErrDenied
		}
		if gateway.RepoCreate(s) {
			if uid == 0 {
				_, e := q.spaceOwner(ctx, r.Space, v.generation)
				if errors.Is(e, sql.ErrNoRows) {
					return nil
				}
				return e
			}
			return q.checkSpaceActor(ctx, s, uid)
		}
		if rest.Route == gateway.RepoList {
			return q.checkSpaceActor(ctx, s, uid)
		}
		if rest.Repo != "" {
			if uid <= 0 {
				return gateway.ErrDenied
			}
			target, e := q.readTarget(ctx, s, rest)
			if e != nil {
				return e
			}
			if (s.Principal.SubjectType == "workspace_owner") != (target.owner == uid) {
				return errState
			}
			_, e = q.actorLogin(ctx, uid)
			return e
		}
		if uid == 0 {
			return q.checkEnrollment(ctx, r, v.generation)
		}
		return q.checkAccess(ctx, s, r, uid)
	})
}

func (q policyRead) spaceOwner(ctx context.Context, space string, generation int64) (int64, error) {
	var owner, gen int64
	var enabled bool
	if e := q.row(ctx, ownerSpace, space).Scan(&owner, &enabled, &gen); e != nil {
		return 0, e
	}
	if gen != generation || owner <= 0 {
		return 0, errState
	}
	if !enabled {
		return 0, gateway.ErrDenied
	}
	return owner, nil
}

func (q policyRead) checkEnrollment(ctx context.Context, r gateway.SmartRequest, gen int64) error {
	_, e := q.spaceOwner(ctx, r.Space, gen)
	if !errors.Is(e, sql.ErrNoRows) {
		return e
	}
	var repo reservation
	e = repo.load(ctx, q.tx, q.k, r, gen)
	if errors.Is(e, sql.ErrNoRows) {
		return nil
	}
	if e != nil {
		return e
	}
	return errState
}

func (q policyRead) checkAccess(ctx context.Context, s *pb.SessionStart, r gateway.SmartRequest, uid int64) error {
	login, e := q.actorLogin(ctx, uid)
	if e != nil {
		return e
	}
	gen := s.Scope.FsGeneration
	owner, e := q.spaceOwner(ctx, r.Space, gen)
	if errors.Is(e, sql.ErrNoRows) {
		return gateway.ErrDenied
	}
	if e != nil {
		return e
	}
	if (s.Principal.SubjectType == "workspace_owner") != (owner == uid) {
		return errState
	}
	var repo reservation
	e = repo.load(ctx, q.tx, q.k, r, gen)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return e
	}
	if !repo.ready {
		if _, e = gateway.OwnerDiscovery(s); e != nil {
			return gateway.ErrDenied
		}
		return nil
	}
	q.repo = repo.id
	_, facts, e := q.repositoryActor(ctx, uid, login, r.Repo)
	if errors.Is(e, sql.ErrNoRows) {
		return errState
	}
	if e != nil {
		return e
	}
	// ParseSmart checks the principal actions and scope. Drive9 checks the
	// specific repository on BindRepo, including for non-members.
	if facts.disabled || r.Receive && facts.archived {
		return gateway.ErrDenied
	}
	return nil
}
