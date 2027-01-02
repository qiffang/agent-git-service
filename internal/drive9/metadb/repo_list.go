package metadb

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"strconv"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
)

const (
	repoFields = "id,name,full_name,default_branch,archived,disabled FROM repositories WHERE tenant_id=? AND fs_id=? AND owner_id=?"
	listRepos  = "SELECT /*+ USE_INDEX(repositories, by_owner_active_name) */ " + repoFields + " AND disabled=? AND name>? ORDER BY name ASC LIMIT ?"
	scopedRepo = "SELECT " + repoFields + " AND name=?"
)

// A nonempty target name requires a successful read binding to target.id.
// Enumerating an owner page uses the active-name index without reservations.
func (q policyRead) repoPage(ctx context.Context, t readTarget, base, after string, size int) ([]any, error) {
	if t.owner <= 0 || size < 1 || size > 100 {
		return nil, errState
	}
	login, err := q.actorLogin(ctx, t.owner)
	if err != nil {
		return nil, err
	}
	if login != "owner-"+t.space {
		return nil, errState
	}
	items := make([]any, 0, size)
	query := listRepos
	args := []any{q.k.tenant, q.k.fs, t.owner, false, after, size}
	if t.name != "" {
		if t.id <= 0 {
			return nil, errState
		}
		query = scopedRepo
		args = []any{q.k.tenant, q.k.fs, t.owner, t.name}
	}
	rows, err := q.tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		item := readTarget{space: t.space, owner: t.owner}
		var full, branch string
		var archived, disabled bool
		if err = rows.Scan(&item.id, &item.name, &full, &branch, &archived, &disabled); err != nil {
			return nil, err
		}
		if t.name != "" {
			if t.id != item.id || t.name != item.name {
				return nil, errState
			}
			if disabled || item.name <= after {
				continue
			}
		}
		if item.id <= 0 || item.name <= after || len(items) >= size || !gateway.CanonicalRepoName(item.name) {
			return nil, errState
		}
		value, err := item.render(base, login, t.owner, item.name, full, branch, archived, disabled)
		if err != nil {
			return nil, err
		}
		items = append(items, value)
		after = item.name
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

func isList(s *pb.SessionStart) bool {
	r, err := gateway.RESTRead(s)
	return err == nil && r.Route == gateway.RepoList
}

func (q policyRead) checkSpaceActor(ctx context.Context, s *pb.SessionStart, uid int64) error {
	owner, err := q.spaceOwner(ctx, s.Principal.Space, s.Scope.FsGeneration)
	if uid == 0 {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err == nil {
			return gateway.ErrDenied
		}
		return err
	}
	if errors.Is(err, sql.ErrNoRows) {
		return gateway.ErrDenied
	}
	if err != nil {
		return err
	}
	if (s.Principal.SubjectType == "workspace_owner") != (uid == owner) {
		return errState
	}
	_, err = q.actorLogin(ctx, uid)
	return err
}

func repoCursor(raw string) (string, int, error) {
	args, err := url.ParseQuery(raw)
	if err != nil {
		return "", 0, err
	}
	for _, key := range []string{"page", "per_page", "after"} {
		if len(args[key]) > 1 {
			return "", 0, errState
		}
	}
	after := args.Get("after")
	if args.Has("page") && args.Get("page") != "1" || after != "" && !gateway.CanonicalRepoName(after) {
		return "", 0, errState
	}
	size := 30
	if args.Has("per_page") {
		size, err = strconv.Atoi(args.Get("per_page"))
		if err != nil || size < 1 || size > 100 {
			return "", 0, errState
		}
	}
	return after, size, nil
}

func (a *Authority) listRepos(ctx context.Context, op *gateway.Operation, r gateway.RESTRequest) error {
	s := op.Start()
	after, size, err := repoCursor(s.HttpRequest.RawQuery)
	if err != nil {
		return op.RespondREST(422, nil)
	}
	k := scope{s.Scope.TenantId, s.Scope.FsId}
	var page []any
	var target readTarget
	err = a.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		q := policyRead{tx: tx, k: k}
		var e error
		if r.Repo != "" {
			target, e = q.readTarget(ctx, s, r)
			return e
		}
		owner, e := q.spaceOwner(ctx, r.Owner, s.Scope.FsGeneration)
		if errors.Is(e, sql.ErrNoRows) {
			return gateway.ErrNotFound
		}
		if e != nil {
			return e
		}
		page, e = q.repoPage(ctx, readTarget{owner: owner, space: r.Owner}, s.HttpRequest.PublicBaseUrl, after, size)
		return e
	})
	if err == nil && r.Repo != "" {
		repo, e := op.Repository(ctx, target, pb.RepoSlot_REPO_SLOT_PRIMARY)
		if e != nil {
			err = e
		} else {
			err = a.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
				var e error
				page, e = (policyRead{tx: tx, k: k}).repoPage(ctx, target, s.HttpRequest.PublicBaseUrl, after, size)
				return e
			})
			if closeErr := repo.Close(); closeErr != nil {
				return closeErr
			}
		}
	}
	if err != nil {
		if gateway.RESTStatus(err) == 404 {
			return op.RespondREST(200, []any{})
		}
		return op.RespondREST(gateway.RESTStatus(err), nil)
	}
	return op.RespondREST(200, page)
}
