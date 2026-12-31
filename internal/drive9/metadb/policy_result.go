package metadb

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"time"
)

const (
	lockPolicyJob   = "SELECT state,attempts,fs_generation FROM ags_policy_coordinations WHERE tenant_id=? AND fs_id=? AND change_id=? FOR UPDATE"
	updatePolicyJob = "UPDATE ags_policy_coordinations SET state=?,attempts=?,next_due=?,updated_ms=? WHERE tenant_id=? AND fs_id=? AND change_id=?"
	firstDue        = "SELECT next_due FROM ags_policy_coordinations WHERE tenant_id=? AND fs_id=? AND state=? ORDER BY next_due ASC,change_id ASC LIMIT 1"
	ensureWake      = "INSERT IGNORE INTO outbox_wakeup (tenant_id,fs_id,bucket,has_pending,next_due) VALUES (?,?,?,?,?)"
)

type policyJob struct {
	k          scope
	id         string
	generation int64
}

// Replays may race the foreground call. The first durable terminal state wins.
func (j policyJob) save(ctx context.Context, tx *sql.Tx, result string, now int64) (string, error) {
	var state string
	var attempts int
	var gen int64
	k := j.k
	if err := tx.QueryRowContext(ctx, lockPolicyJob, k.tenant, k.fs, j.id).Scan(&state, &attempts, &gen); err != nil {
		return "", err
	}
	if gen != j.generation || attempts < 0 {
		return "", errState
	}
	if state == "done" || state == "terminal" {
		return state, nil
	}
	if state != "pending" {
		return "", errState
	}
	var due int64
	switch result {
	case "pending":
		if attempts == math.MaxInt32 {
			return "", errState
		}
		due = now + min(30000, int64(1000)<<min(attempts, 5))
		attempts++
	case "done", "terminal":
	default:
		return "", errState
	}
	err := exactlyOne(tx.ExecContext(ctx, updatePolicyJob, result, attempts, due, now, k.tenant, k.fs, j.id))
	return result, err
}

// Serialize wake changes before taking the READ COMMITTED snapshot. A
// concurrent enqueue either appears in this read or updates the wake later.
func refreshWake(ctx context.Context, tx *sql.Tx, k scope) error {
	bucket := bucketFor(k)
	var pending bool
	var due int64
	lock := func() error { return tx.QueryRowContext(ctx, lockDue, k.tenant, k.fs, bucket).Scan(&pending, &due) }
	err := lock()
	if errors.Is(err, sql.ErrNoRows) {
		if _, err = tx.ExecContext(ctx, ensureWake, k.tenant, k.fs, bucket, false, 0); err != nil {
			return err
		}
		err = lock()
	}
	if err != nil {
		return err
	}
	var first int64
	err = tx.QueryRowContext(ctx, firstDue, k.tenant, k.fs, "pending").Scan(&first)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if pending == (err == nil) && due == first {
		return nil
	}
	return exactlyOne(tx.ExecContext(ctx, setDue, err == nil, first, k.tenant, k.fs, bucket))
}

func (s *Store) finishPolicy(ctx context.Context, j policyJob, result string) (string, error) {
	var final string
	err := s.run(ctx, j.k, func(ctx context.Context, tx *sql.Tx) error {
		var err error
		final, err = j.save(ctx, tx, result, time.Now().UnixMilli())
		if err != nil {
			return err
		}
		return refreshWake(ctx, tx, j.k)
	})
	if err != nil {
		return "", err
	}
	return final, nil
}
