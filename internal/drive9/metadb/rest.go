package metadb

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"github.com/ngaut/agent-git-service/internal/gitstore"
)

type readTarget struct {
	id, owner   int64
	space, name string
}

func (q policyRead) readTarget(ctx context.Context, s *pb.SessionStart, r gateway.RESTRequest) (readTarget, error) {
	space, gen := s.Principal.Space, s.Scope.FsGeneration
	owner, err := q.spaceOwner(ctx, space, gen)
	if errors.Is(err, sql.ErrNoRows) {
		return readTarget{}, gateway.ErrNotFound
	}
	if err != nil {
		return readTarget{}, err
	}
	if r.Owner != space {
		login, err := q.actorLogin(ctx, owner)
		if err != nil {
			return readTarget{}, err
		}
		if login != "owner-"+space || login != r.Owner {
			return readTarget{}, gateway.ErrNotFound
		}
	}
	var repo reservation
	err = repo.load(ctx, q.tx, q.k, gateway.SmartRequest{Space: space, Repo: r.Repo}, gen)
	if errors.Is(err, sql.ErrNoRows) || err == nil && !repo.ready {
		return readTarget{}, gateway.ErrNotFound
	}
	if err != nil {
		return readTarget{}, err
	}
	return readTarget{id: repo.id, owner: owner, space: space, name: r.Repo}, nil
}

func (t readTarget) ResolveRepository(_ context.Context, s *pb.SessionStart, _ uint64, slot pb.RepoSlot) (*pb.BindRepoRequest, error) {
	r, err := gateway.RESTRead(s)
	if err != nil || slot != pb.RepoSlot_REPO_SLOT_PRIMARY || s.Principal.Space != t.space || r.Repo != t.name || t.id <= 0 {
		return nil, gateway.ErrDenied
	}
	return &pb.BindRepoRequest{Slot: slot, Space: t.space, RepoName: t.name, RepoId: strconv.FormatInt(t.id, 10), Mode: pb.AccessMode_ACCESS_MODE_READ_ONLY}, nil
}

func (q policyRead) repoJSON(ctx context.Context, t readTarget, base string) (any, error) {
	var id int64
	var stored, full, branch string
	var archived, disabled bool
	if err := q.row(ctx, repoQuery, q.repo).Scan(&id, &stored, &full, &branch, &archived, &disabled); err != nil {
		return nil, err
	}
	login, err := q.actorLogin(ctx, id)
	if err != nil {
		return nil, err
	}
	return t.render(base, login, id, stored, full, branch, archived, disabled)
}

func (t readTarget) render(base, login string, id int64, stored, full, branch string, archived, disabled bool) (any, error) {
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || u.ForceQuery || strings.Contains(base, "#") || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Scheme != "https" && u.Scheme != "http" {
		return nil, gateway.ErrProtocol
	}
	branch, err = defaultShort(branch)
	if err != nil || login != "owner-"+t.space || stored != t.name || full != login+"/"+t.name || id <= 0 || id != t.owner {
		return nil, errState
	}
	if disabled {
		return nil, gateway.ErrDenied
	}
	return map[string]any{"id": t.id, "name": t.name, "full_name": full, "private": true, "default_branch": branch, "archived": archived, "disabled": disabled, "owner": map[string]any{"id": id, "login": login, "type": "User"}, "clone_url": strings.TrimRight(base, "/") + "/" + t.name + ".git"}, nil
}

func (a *Authority) readREST(ctx context.Context, op *gateway.Operation, r gateway.RESTRequest) error {
	if r.Route == gateway.RepoList {
		return a.listRepos(ctx, op, r)
	}
	s := op.Start()
	k := scope{s.Scope.TenantId, s.Scope.FsId}
	var target readTarget
	err := a.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		var e error
		target, e = (policyRead{tx: tx, k: k}).readTarget(ctx, s, r)
		return e
	})
	if err != nil {
		return op.RespondREST(gateway.RESTStatus(err), nil)
	}
	repo, err := op.Repository(ctx, target, pb.RepoSlot_REPO_SLOT_PRIMARY)
	if err != nil {
		return op.RespondREST(gateway.RESTStatus(err), nil)
	}
	var value any
	if strings.HasSuffix(r.Route, "/branches") {
		value, err = a.listBranches(ctx, k, target, s.HttpRequest, repo)
	} else {
		value, err = a.readBound(ctx, k, target, r, s.HttpRequest.PublicBaseUrl, repo)
	}
	if closeErr := repo.Close(); closeErr != nil {
		return closeErr
	}
	if errors.Is(err, gitstore.ErrBranchLimit) {
		return op.RespondREST(422, nil)
	}
	if err != nil {
		return op.RespondREST(gateway.RESTStatus(err), nil)
	}
	return op.RespondREST(200, value)
}

func (a *Authority) readBound(ctx context.Context, k scope, t readTarget, r gateway.RESTRequest, base string, repo *gitstore.RepoSession) (any, error) {
	var value any
	var protected bool
	err := a.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		q := policyRead{tx, k, t.id}
		var e error
		value, e = q.repoJSON(ctx, t, base)
		if e == nil && strings.HasSuffix(r.Route, "/protection") {
			value, e = q.protectionJSON(ctx, r.Branch)
			return e
		}
		if e != nil || r.Branch == "" || !strings.HasSuffix(r.Route, "/branches/*") {
			return e
		}
		b, e := q.protection(ctx, actor{}, receive.Update{Ref: "refs/heads/" + r.Branch, New: zeroOID})
		protected = b != nil
		return e
	})
	if err != nil || r.Branch == "" || strings.HasSuffix(r.Route, "/protection") {
		return value, err
	}
	sha, err := repo.HeadSHA(ctx, r.Branch)
	if errors.Is(err, plumbing.ErrReferenceNotFound) {
		return nil, gateway.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if strings.HasSuffix(r.Route, "/branches/*") {
		return branchJSON(r.Branch, sha, protected), nil
	}
	return refJSON("refs/heads/"+r.Branch, sha), nil
}

func refJSON(ref, sha string) any {
	return map[string]any{"ref": ref, "object": map[string]string{"type": "commit", "sha": sha}}
}

func (q policyRead) protectionJSON(ctx context.Context, branch string) (any, error) {
	row, err := q.protectionRow(ctx, branch)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, gateway.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	b := row.guard
	if _, err = b.parse(actor{}, row.restriction, row.review, row.checks); err != nil {
		return nil, err
	}
	return row.response(), nil
}

func (row protectionRow) response() map[string]any {
	b := row.guard
	return map[string]any{
		"enforce_admins": b.enforceAdmins, "required_signatures": b.needsSignature,
		"allow_force_pushes": b.allowForce, "allow_deletions": b.allowDelete,
		"restrictions":                  policyJSON(row.restriction),
		"required_pull_request_reviews": policyJSON(row.review),
		"required_status_checks":        policyJSON(row.checks),
	}
}

func policyJSON(raw string) json.RawMessage {
	if !configured(raw) {
		return nil
	}
	return json.RawMessage(raw)
}

func branchJSON(name, sha string, protected bool) any {
	return map[string]any{"name": name, "commit": map[string]string{"sha": sha}, "protected": protected}
}

// Match the standalone REST pagination defaults without multiplying untrusted page numbers first.
func branchPage(rows []string, raw string) []string {
	args, _ := url.ParseQuery(raw)
	page, _ := strconv.Atoi(args.Get("page"))
	size, _ := strconv.Atoi(args.Get("per_page"))
	if size < 1 {
		size = 30
	}
	size = min(size, 100)
	page = max(page, 1)
	if page-1 > len(rows)/size {
		return nil
	}
	sort.Strings(rows)
	rows = rows[(page-1)*size:]
	return rows[:min(size, len(rows))]
}

func (a *Authority) listBranches(ctx context.Context, k scope, t readTarget, h *pb.HttpRequestMeta, repo *gitstore.RepoSession) (any, error) {
	// Check disabled repositories before returning any scan-dependent status.
	if err := a.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		_, err := (policyRead{tx, k, t.id}).repoJSON(ctx, t, h.PublicBaseUrl)
		return err
	}); err != nil {
		return nil, err
	}
	// Keep filesystem RPCs outside the metadata transaction.
	rows, err := repo.BranchNames(ctx)
	if err != nil {
		return nil, err
	}
	rows = branchPage(rows, h.RawQuery)
	heads := make([]string, len(rows))
	for i, name := range rows {
		heads[i], err = repo.HeadSHA(ctx, name)
		if err != nil {
			return nil, err
		}
	}
	result := make([]any, len(rows))
	err = a.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		q := policyRead{tx, k, t.id}
		if _, e := q.repoJSON(ctx, t, h.PublicBaseUrl); e != nil {
			return e
		}
		for i, row := range rows {
			b, e := q.protection(ctx, actor{}, receive.Update{Ref: "refs/heads/" + row, New: zeroOID})
			if e != nil {
				return e
			}
			result[i] = branchJSON(row, heads[i], b != nil)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}
