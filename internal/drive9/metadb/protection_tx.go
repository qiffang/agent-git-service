package metadb

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strings"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
)

const (
	lockChange        = change + " FOR UPDATE"
	putPending        = "INSERT INTO ags_policy_coordinations (tenant_id,fs_id,change_id,fs_generation,state,attempts,next_due,updated_ms) VALUES (?,?,?,?,?,?,?,?)"
	advanceSession    = "UPDATE ags_sessions SET auth_epoch=? WHERE tenant_id=? AND fs_id=? AND session_id=? AND fs_generation=? AND auth_epoch=? AND op_id=?"
	lockProtection    = "SELECT repo_id FROM branch_protections WHERE tenant_id=? AND fs_id=? AND repo_id=? AND branch_name=? FOR UPDATE"
	putProtection     = "INSERT INTO branch_protections (tenant_id,fs_id,repo_id,branch_name,enforce_admins,required_signatures,allow_force_pushes,allow_deletions,restrictions_json,required_pull_request_json,required_status_checks_json) VALUES (?,?,?,?,?,?,?,?,?,?,?)"
	replaceProtection = "UPDATE branch_protections SET enforce_admins=?,required_signatures=?,allow_force_pushes=?,allow_deletions=?,restrictions_json=?,required_pull_request_json=?,required_status_checks_json=? WHERE tenant_id=? AND fs_id=? AND repo_id=? AND branch_name=?"
	deleteProtection  = "DELETE FROM branch_protections WHERE tenant_id=? AND fs_id=? AND repo_id=? AND branch_name=?"
	lockDue           = "SELECT has_pending,next_due FROM outbox_wakeup WHERE tenant_id=? AND fs_id=? AND bucket=? FOR UPDATE"
	setDue            = "UPDATE outbox_wakeup SET has_pending=?,next_due=? WHERE tenant_id=? AND fs_id=? AND bucket=?"
)

var errPolicyConflict = errors.New("policy change already recorded")

// A nil replacement means DELETE. The row lock distinguishes a missing
// branch policy from an unchanged PUT, whose affected row count may be zero.
func (q policyRead) replacePolicy(ctx context.Context, branch string, p *protectionRow) error {
	var id int64
	err := q.row(ctx, lockProtection, q.repo, branch).Scan(&id)
	missing := errors.Is(err, sql.ErrNoRows)
	if err != nil && !missing {
		return err
	}
	k := q.k
	if p == nil {
		if missing {
			return gateway.ErrNotFound
		}
		return exactlyOne(q.tx.ExecContext(ctx, deleteProtection, k.tenant, k.fs, q.repo, branch))
	}
	b := p.guard
	if missing {
		return exactlyOne(q.tx.ExecContext(ctx, putProtection, k.tenant, k.fs, q.repo, branch, b.enforceAdmins, b.needsSignature, b.allowForce, b.allowDelete, p.restriction, p.review, p.checks))
	}
	_, err = q.tx.ExecContext(ctx, replaceProtection, b.enforceAdmins, b.needsSignature, b.allowForce, b.allowDelete, p.restriction, p.review, p.checks, k.tenant, k.fs, q.repo, branch)
	return err
}

func (q policyRead) enqueueWake(ctx context.Context, now int64) error {
	k := q.k
	bucket := bucketFor(k)
	var pending bool
	var due int64
	err := q.row(ctx, lockDue, bucket).Scan(&pending, &due)
	if errors.Is(err, sql.ErrNoRows) {
		return exactlyOne(q.tx.ExecContext(ctx, seedWake, k.tenant, k.fs, bucket, true, now))
	}
	if err != nil || pending && due <= now {
		return err
	}
	return exactlyOne(q.tx.ExecContext(ctx, setDue, true, now, k.tenant, k.fs, bucket))
}

func (q policyRead) writableTarget(ctx context.Context, t readTarget) error {
	var owner int64
	var name, full, def string
	var archived, disabled bool
	if err := q.row(ctx, lockBusinessRepo, q.repo).Scan(&owner, &name, &full, &def, &archived, &disabled); err != nil {
		return err
	}
	if owner != t.owner || name != t.name || full != "owner-"+t.space+"/"+t.name {
		return errState
	}
	if archived || disabled {
		return gateway.ErrDenied
	}
	return nil
}

// Keep the policy, caller's session, all gates and retry record atomic.
// Never call Drive9 while holding these locks.
func (s *Store) commitProtection(ctx context.Context, st *pb.SessionStart, epoch uint64, target readTarget, branch string, row *protectionRow) error {
	k := scope{st.Scope.TenantId, st.Scope.FsId}
	gen := st.Scope.FsGeneration
	id := "policy:" + st.OpId
	return s.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		v, err := lockShards(ctx, tx, k, gen)
		if err != nil {
			return err
		}
		if v.deleted || v.epoch < 1 || v.epoch == math.MaxInt64 || uint64(v.epoch) != epoch {
			return gateway.ErrDenied
		}
		q := policyRead{tx, k, target.id}
		var prior state
		var deleted bool
		err = q.row(ctx, lockChange, id).Scan(&prior.epoch, &prior.deleted, &prior.generation, &deleted)
		if err == nil {
			return errPolicyConflict
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		now := time.Now().UnixMilli()
		if now >= st.Limits.DeadlineUnixMs {
			return gateway.ErrDenied
		}
		if err = exactlyOne(tx.ExecContext(ctx, putPending, k.tenant, k.fs, id, gen, "pending", 0, now, now)); err != nil {
			return err
		}
		next := v.epoch + 1
		if err = exactlyOne(tx.ExecContext(ctx, advanceSession, next, k.tenant, k.fs, strings.ToLower(st.SessionId), gen, v.epoch, st.OpId)); err != nil {
			return err
		}
		// Preserve the lock order, but check repository access before
		// revealing whether a protection row exists.
		policyErr := q.replacePolicy(ctx, branch, row)
		if policyErr != nil && !errors.Is(policyErr, gateway.ErrNotFound) {
			return policyErr
		}
		if err = q.writableTarget(ctx, target); err != nil {
			return err
		}
		if policyErr != nil {
			return policyErr
		}
		for i := 0; i < 16; i++ {
			if err = exactlyOne(tx.ExecContext(ctx, advance, next, false, k.tenant, k.fs, i)); err != nil {
				return err
			}
		}
		if err = exactlyOne(tx.ExecContext(ctx, record, k.tenant, k.fs, id, next, false, gen, false, 0)); err != nil {
			return err
		}
		return q.enqueueWake(ctx, now)
	})
}
