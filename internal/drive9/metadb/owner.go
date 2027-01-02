package metadb

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"math"
	"net/url"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"google.golang.org/protobuf/proto"
)

func enrollmentRoute(start *pb.SessionStart) (gateway.SmartRequest, error) {
	if gateway.RepoCreate(start) {
		if e := gateway.CheckRepoCreate(start); e != nil {
			return gateway.SmartRequest{}, e
		}
		return gateway.SmartRequest{Space: start.Principal.Space}, nil
	}
	return gateway.OwnerDiscovery(start)
}

// OwnerPolicy is an explicit opt-in to first push or REST creation enrollment. Check pending
// denials and local policy for the exact target before permitting enrollment.
// The normal repository and branch checks still apply to every operation.
type OwnerPolicy interface {
	AuthorizeEnrollment(context.Context, *pb.SessionStart, gateway.SmartRequest, uint64) error
}

func (a *Authority) enrollment(ctx context.Context, k scope, start *pb.SessionStart) (uint64, error) {
	p, ok := a.policy.(OwnerPolicy)
	if !ok {
		return 0, nil
	}
	route, e := enrollmentRoute(start)
	if e != nil {
		return 0, nil
	}
	var epoch uint64
	e = a.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		v, e := readState(tx.QueryRowContext(ctx, gate, k.tenant, k.fs, shardFor(start.OpId)))
		if e != nil {
			return e
		}
		if v.deleted || v.generation != start.Scope.FsGeneration {
			return gateway.ErrDenied
		}
		epoch = uint64(v.epoch)
		var id int64
		var enabled bool
		var gen int64
		e = tx.QueryRowContext(ctx, ownerSpace, k.tenant, k.fs, route.Space).Scan(&id, &enabled, &gen)
		if errors.Is(e, sql.ErrNoRows) {
			return nil
		}
		if e != nil {
			return e
		}
		if id <= 0 || gen != v.generation {
			return errState
		}
		if !enabled {
			return gateway.ErrDenied
		}
		epoch = 0 // Existing spaces follow ordinary admission without allocating IDs.
		return nil
	})
	if e != nil || epoch == 0 {
		return 0, e
	}
	if e = p.AuthorizeEnrollment(ctx, proto.Clone(start).(*pb.SessionStart), route, epoch); e != nil {
		return 0, e
	}
	return epoch, nil
}

// The user sequence serializes enrollment across spaces, including existing
// mappings. A counter is never initialized or reset here.
func reserveUser(ctx context.Context, tx *sql.Tx, k scope, sub gateway.Subject, gen int64) (int64, bool, error) {
	var next int64
	if e := tx.QueryRowContext(ctx, lockSequence, k.tenant, k.fs, "user").Scan(&next); e != nil {
		return 0, false, e
	}
	if next < 1 {
		return 0, false, errState
	}
	var user int64
	e := tx.QueryRowContext(ctx, mapping, k.tenant, k.fs, sub.Type, sub.ID, gen).Scan(&user)
	create := errors.Is(e, sql.ErrNoRows)
	if e != nil && !create {
		return 0, false, e
	}
	if create {
		if next == math.MaxInt64 {
			return 0, false, errState
		}
		user = next
		if e := exactlyOne(tx.ExecContext(ctx, incrementSequence, next+1, k.tenant, k.fs, "user", next)); e != nil {
			return 0, false, e
		}
	} else if user <= 0 || user >= next {
		return 0, false, errState
	}
	return user, create, nil
}

// Recheck the mapping under the sequence lock. A concurrent admission on
// another gate shard may have created it since the first lookup.
func enrollKey(ctx context.Context, tx *sql.Tx, k scope, sub gateway.Subject, gen int64) (int64, bool, error) {
	user, create, err := reserveUser(ctx, tx, k, sub, gen)
	if err != nil || !create {
		return user, create, err
	}
	digest := sha256.Sum256([]byte(sub.Type + "\x00" + sub.ID))
	login := "key-" + hex.EncodeToString(digest[:8])
	return user, true, exactlyOne(tx.ExecContext(ctx, insertUser, k.tenant, k.fs, user, "User", login))
}

func reserveOwner(ctx context.Context, tx *sql.Tx, k scope, sub gateway.Subject, space string, gen int64) (int64, bool, error) {
	user, create, e := reserveUser(ctx, tx, k, sub, gen)
	if e != nil {
		return 0, false, e
	}
	var existing, priorGen int64
	var enabled bool
	e = tx.QueryRowContext(ctx, lockOwner, k.tenant, k.fs, space).Scan(&existing, &enabled, &priorGen)
	if e == nil {
		if create || user != existing || priorGen != gen {
			return 0, false, errState
		}
		if !enabled {
			return 0, false, gateway.ErrDenied
		}
		return user, false, nil
	}
	if !errors.Is(e, sql.ErrNoRows) {
		return 0, false, e
	}
	return user, create, exactlyOne(tx.ExecContext(ctx, insertOwner, k.tenant, k.fs, space, gen, user, true))
}

func verifyOwner(ctx context.Context, tx *sql.Tx, k scope, space string, user, gen int64) error {
	var existing, priorGen int64
	var enabled bool
	e := tx.QueryRowContext(ctx, ownerSpace, k.tenant, k.fs, space).Scan(&existing, &enabled, &priorGen)
	if errors.Is(e, sql.ErrNoRows) {
		return gateway.ErrDenied
	}
	if e != nil {
		return e
	}
	if existing <= 0 || priorGen != gen {
		return errState
	}
	if !enabled {
		return gateway.ErrDenied
	}
	// A zero user means no subject mapping was found. An active space
	// must always have its corresponding mapping.
	if existing != user {
		return errState
	}
	return nil
}

// Keep the signed Drive9 subject unchanged. Only the local owner identity
// and session pin are scoped to the requested space.
func localSubject(s *pb.SessionStart) (gateway.Subject, error) {
	sub, err := gateway.ForegroundSubject(s)
	if err != nil || sub.Type != "workspace_owner" {
		return sub, err
	}
	return workspaceOwner(scope{sub.TenantID, sub.FSID}, s.Principal.Space), nil
}

func workspaceOwner(k scope, space string) gateway.Subject {
	return gateway.Subject{TenantID: k.tenant, FSID: k.fs, Type: "workspace_owner", ID: "drive9_owner:" + url.QueryEscape(k.fs) + ":" + space}
}
