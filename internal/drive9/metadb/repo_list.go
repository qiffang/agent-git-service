package metadb

import (
	"context"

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
