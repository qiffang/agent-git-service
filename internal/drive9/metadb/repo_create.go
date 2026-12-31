package metadb

import (
	"bytes"
	"context"
	"database/sql"
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
)

type createRequest struct {
	Name          string `json:"name"`
	Description   string `json:"description"`
	DefaultBranch string `json:"default_branch"`
	Private       bool   `json:"private"`
}

func (a *Authority) createRepo(ctx context.Context, op *gateway.Operation, server *gateway.Server, backend pb.Drive9GitBackendClient) error {
	s := op.Start()
	if err := gateway.CheckRepoCreate(s); err != nil {
		return op.RespondREST(403, nil)
	}
	body, status, err := op.ReadRESTBody()
	if err != nil {
		return err
	}
	if status != 0 {
		return op.RespondREST(status, nil)
	}
	if !bytes.HasPrefix(bytes.TrimSpace(body), []byte("{")) {
		return op.RespondREST(400, nil)
	}
	req := createRequest{DefaultBranch: "main", Private: true}
	if decodePolicy(string(body), &req) != nil || !gateway.CanonicalRepoName(req.Name) || !req.Private {
		return op.RespondREST(422, nil)
	}
	if name := s.Principal.ScopedRepoName; name != "" && req.Name != name {
		return op.RespondREST(403, nil)
	}
	if req.DefaultBranch == "" {
		req.DefaultBranch = "main"
	}
	if !validInitialBranch(req.DefaultBranch) {
		return op.RespondREST(422, nil)
	}

	d := &discovery{a: a, server: server, backend: backend, create: &req}
	repo, err := op.Repository(ctx, d, pb.RepoSlot_REPO_SLOT_PRIMARY)
	if err != nil {
		return op.RespondREST(gateway.CreateStatus(err), nil)
	}
	created := d.creating
	if created {
		err = d.transition(ctx, true)
	}
	if closeErr := repo.Close(); closeErr != nil {
		return closeErr
	}
	if err != nil {
		return op.RespondREST(gateway.RESTStatus(err), nil)
	}
	if !created {
		return op.RespondREST(422, nil)
	}
	var value any
	err = a.run(ctx, d.k, func(ctx context.Context, tx *sql.Tx) error {
		q := policyRead{tx: tx, k: d.k, repo: d.current.id}
		owner, e := q.spaceOwner(ctx, d.route.Space, s.Scope.FsGeneration)
		if e != nil {
			return e
		}
		value, e = q.repoJSON(ctx, readTarget{id: d.current.id, owner: owner, space: d.route.Space, name: req.Name}, s.HttpRequest.PublicBaseUrl)
		return e
	})
	if err != nil {
		return op.RespondREST(gateway.RESTStatus(err), nil)
	}
	return op.RespondREST(201, value)
}

func validInitialBranch(short string) bool {
	if short == "" || strings.HasPrefix(short, "refs/") || len("refs/heads/")+len(short) > 1024 || plumbing.NewBranchReferenceName(short).Validate() != nil {
		return false
	}
	for i := 0; i < len(short); i++ {
		if short[i] <= 0x20 || short[i] >= 0x7f {
			return false
		}
	}
	return true
}

// Check the stored identity before asking Drive9 to verify directory access.
func (d *discovery) checkExisting(ctx context.Context, tx *sql.Tx) error {
	q := policyRead{tx: tx, k: d.k, repo: d.current.id}
	owner, err := q.spaceOwner(ctx, d.route.Space, d.start.Scope.FsGeneration)
	if err != nil {
		return err
	}
	var id int64
	var name, full, branch string
	var archived, disabled bool
	if err = q.row(ctx, repoQuery, d.current.id).Scan(&id, &name, &full, &branch, &archived, &disabled); err != nil {
		return err
	}
	if disabled {
		return gateway.ErrDenied
	}
	if owner != id || name != d.route.Repo || full != "owner-"+d.route.Space+"/"+name {
		return errState
	}
	return nil
}
