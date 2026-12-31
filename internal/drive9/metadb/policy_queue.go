package metadb

import (
	"context"
	"database/sql"
	"strings"
)

const dueJobs = "SELECT change_id,fs_generation FROM ags_policy_coordinations WHERE tenant_id=? AND fs_id=? AND state=? AND next_due<=? ORDER BY next_due ASC,change_id ASC LIMIT 4"

// A nonempty tenant marks an active keyset cursor.
type wakeKey struct {
	scope
	due int64
}

func (s *Store) dueWorkspaces(ctx context.Context, bucket uint8, now int64, cur wakeKey) ([]wakeKey, error) {
	var work []wakeKey
	read := func(query string, args ...any) error {
		if len(work) == 32 {
			return nil
		}
		rows, err := s.scheduler.QueryContext(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for len(work) < 32 && rows.Next() {
			var w wakeKey
			if err := rows.Scan(&w.tenant, &w.fs, &w.due); err != nil {
				return err
			}
			if w.tenant == "" || w.fs == "" || len(w.tenant) > 255 || len(w.fs) > 255 || w.due < 0 || w.due > now || bucketFor(w.scope) != uint32(bucket) {
				return errState
			}
			work = append(work, w)
		}
		return rows.Err()
	}
	lower := int64(-1)
	if cur.tenant != "" {
		lower = cur.due
		if lower <= now {
			if err := read(dueWakeSameTenant, bucket, lower, cur.tenant, cur.fs); err != nil {
				return nil, err
			}
			if err := read(dueWakeSameDue, bucket, lower, cur.tenant); err != nil {
				return nil, err
			}
		}
	}
	if err := read(dueWakeAfterDue, bucket, lower, now); err != nil {
		return nil, err
	}
	return work, nil
}

func (s *Store) duePolicies(ctx context.Context, k scope, now int64) ([]policyJob, error) {
	var jobs []policyJob
	err := s.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, dueJobs, k.tenant, k.fs, "pending", now)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			j := policyJob{k: k}
			if err := rows.Scan(&j.id, &j.generation); err != nil {
				return err
			}
			if !strings.HasPrefix(j.id, "policy:") || j.generation < 1 || len(jobs) >= 4 {
				return errState
			}
			jobs = append(jobs, j)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return jobs, nil
}
