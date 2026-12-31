package metadb

import (
	"context"
	"database/sql"
	"strings"
)

const dueJobs = "SELECT change_id,fs_generation FROM ags_policy_coordinations WHERE tenant_id=? AND fs_id=? AND state=? AND next_due<=? ORDER BY next_due ASC,change_id ASC LIMIT 4"

func (s *Store) dueWorkspaces(ctx context.Context, bucket uint8, now int64) ([]scope, error) {
	rows, err := s.scheduler.QueryContext(ctx, dueWake, bucket, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var work []scope
	for rows.Next() {
		var k scope
		if err := rows.Scan(&k.tenant, &k.fs); err != nil {
			return nil, err
		}
		if k.tenant == "" || k.fs == "" || bucketFor(k) != uint32(bucket) || len(work) >= 32 {
			return nil, errState
		}
		work = append(work, k)
	}
	return work, rows.Err()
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
