package metadb

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
)

const (
	userQuery    = "SELECT type,login FROM users WHERE tenant_id=? AND fs_id=? AND id=?"
	repoQuery    = "SELECT owner_id,name,full_name,default_branch,archived,disabled FROM repositories WHERE tenant_id=? AND fs_id=? AND id=?"
	collabQuery  = "SELECT permission FROM collaborators WHERE tenant_id=? AND fs_id=? AND repo_id=? AND user_id=?"
	orgQuery     = "SELECT role,default_repository_permission FROM organization_members WHERE tenant_id=? AND fs_id=? AND organization_id=? AND user_id=?"
	membersQuery = "SELECT team_id FROM team_members WHERE tenant_id=? AND fs_id=? AND user_id=?"
	teamQuery    = "SELECT organization_id,slug FROM teams WHERE tenant_id=? AND fs_id=? AND id=?"
	grantQuery   = "SELECT permission FROM team_repositories WHERE tenant_id=? AND fs_id=? AND repo_id=? AND team_id=?"
	branchQuery  = "SELECT enforce_admins,required_signatures,allow_force_pushes,allow_deletions,restrictions_json,required_pull_request_json,required_status_checks_json FROM branch_protections WHERE tenant_id=? AND fs_id=? AND repo_id=? AND branch_name=?"
	rulesQuery   = "SELECT target,enforcement,conditions_json,rules_json FROM rulesets WHERE tenant_id=? AND fs_id=? AND repo_id=?"
	latest       = " ORDER BY updated_at DESC,id DESC LIMIT 1"
	statusQuery  = "SELECT updated_at,state FROM commit_statuses WHERE tenant_id=? AND fs_id=? AND repo_id=? AND commit_sha=? AND context=?" + latest
	runQuery     = "SELECT updated_at,status,conclusion FROM workflow_runs WHERE tenant_id=? AND fs_id=? AND repo_id=? AND head_sha=? AND name=?" + latest
)

type policyRead struct {
	tx   *sql.Tx
	k    scope
	repo int64
}

func (p policyRead) row(ctx context.Context, q string, args ...any) *sql.Row {
	return p.tx.QueryRowContext(ctx, q, append([]any{p.k.tenant, p.k.fs}, args...)...)
}
func (a *actor) grant(value string) error {
	var r repoRole
	switch value {
	case "none":
		return nil
	case "read", "pull":
		r = readRole
	case "triage":
		r = triageRole
	case "write", "push":
		r = writeRole
	case "maintain":
		r = maintainRole
	case "admin":
		r = adminRole
	default:
		return errState
	}
	a.role = max(a.role, r)
	return nil
}
func (p policyRead) permission(ctx context.Context, a *actor, q string, id int64) error {
	var perm string
	err := p.row(ctx, q, p.repo, id).Scan(&perm)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return a.grant(perm)
}
func (p policyRead) organization(ctx context.Context, a *actor, owner, user int64) error {
	var role, perm string
	err := p.row(ctx, orgQuery, owner, user).Scan(&role, &perm)
	if err == nil {
		if err = a.grant(perm); err != nil {
			return err
		}
		switch role {
		case "owner", "admin":
			a.role = adminRole
		case "member":
		default:
			return errState
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	rows, err := p.tx.QueryContext(ctx, membersQuery, p.k.tenant, p.k.fs, user)
	if err != nil {
		return err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if rows.Scan(&id) != nil || id <= 0 {
			return errState
		}
		ids = append(ids, id)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for _, id := range ids {
		var org int64
		var slug string
		if err = p.row(ctx, teamQuery, id).Scan(&org, &slug); err != nil {
			return err
		}
		if org <= 0 || strings.TrimSpace(slug) == "" {
			return errState
		}
		if org != owner {
			continue
		}
		a.teams = append(a.teams, slug)
		if err = p.permission(ctx, a, grantQuery, id); err != nil {
			return err
		}
	}
	return nil
}

func (p policyRead) status(ctx context.Context, sha, name string) (bool, error) {
	var cs, wr time.Time
	var state, status, conclusion string
	e := p.row(ctx, statusQuery, p.repo, sha, name).Scan(&cs, &state)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return false, e
	}
	if e == nil && cs.IsZero() {
		return false, errState
	}
	e = p.row(ctx, runQuery, p.repo, sha, name).Scan(&wr, &status, &conclusion)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return false, e
	}
	if e == nil && wr.IsZero() {
		return false, errState
	}
	return latestPassed(cs, state == "success", wr, status == "completed" && conclusion == "success"), nil
}
func latestPassed(cs time.Time, commit bool, wr time.Time, run bool) bool {
	if cs.After(wr) {
		return commit
	}
	if wr.After(cs) {
		return run
	}
	return !cs.IsZero() && commit && run
}
