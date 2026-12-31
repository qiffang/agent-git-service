package metadb

import (
	"context"
	"database/sql"
	"errors"
	"strconv"

	"github.com/go-git/go-git/v5/plumbing"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"github.com/ngaut/agent-git-service/internal/gitstore"
)

type refTarget struct {
	readTarget
	store  *Store
	update receive.Update
	force  bool
}

func (t *refTarget) ResolveRepository(_ context.Context, st *pb.SessionStart, _ uint64, slot pb.RepoSlot) (*pb.BindRepoRequest, error) {
	r, err := gateway.RESTSession(st)
	if err != nil || !r.RefWrite() || slot != pb.RepoSlot_REPO_SLOT_PRIMARY || t.space != st.Principal.Space || r.Repo != t.name || t.id <= 0 {
		return nil, gateway.ErrDenied
	}
	return &pb.BindRepoRequest{Slot: slot, Space: t.space, RepoName: t.name, RepoId: strconv.FormatInt(t.id, 10), Mode: pb.AccessMode_ACCESS_MODE_READ_WRITE}, nil
}

func (t *refTarget) AuthorizeRefs(ctx context.Context, st *pb.SessionStart, epoch uint64, id, source string, updates []receive.Update) (map[receive.Update]gateway.RefDecision, error) {
	req, err := t.ResolveRepository(ctx, st, epoch, pb.RepoSlot_REPO_SLOT_PRIMARY)
	if err != nil || id != req.RepoId || source != "go_commit" || len(updates) != 1 || t.update.Ref == "" || updates[0] != t.update {
		return nil, gateway.ErrDenied
	}
	sub, err := localSubject(st)
	if err != nil {
		return nil, err
	}
	route := gateway.SmartRequest{Space: t.space, Repo: t.name, Receive: true}
	result, err := t.store.authorizeUpdates(ctx, st, epoch, sub, route, t.id, updates)
	if err != nil {
		return nil, err
	}
	if !t.force && result[t.update] == gateway.PermitForceOrDelete {
		result[t.update] = gateway.RequireFastForward
	}
	if t.force && result[t.update] != gateway.PermitForceOrDelete {
		result[t.update] = gateway.RejectRef
	}
	return result, nil
}

func (a *Authority) writeRef(ctx context.Context, op *gateway.Operation, r gateway.RESTRequest, s *gateway.Server, b pb.Drive9GitBackendClient) error {
	st := op.Start()
	k := scope{st.Scope.TenantId, st.Scope.FsId}
	target := &refTarget{store: a.Store}
	err := a.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		q := policyRead{tx: tx, k: k}
		var e error
		target.readTarget, e = q.readTarget(ctx, st, r)
		return e
	})
	if err != nil {
		return op.RespondREST(refStatus(err), nil)
	}
	repo, err := op.Repository(ctx, target, pb.RepoSlot_REPO_SLOT_PRIMARY)
	if err != nil {
		return op.RespondREST(refStatus(err), nil)
	}
	code, value, err := target.apply(ctx, op, r, repo, s, b)
	if closeErr := repo.Close(); closeErr != nil {
		return closeErr
	}
	if err != nil {
		return err
	}
	return op.RespondREST(code, value)
}

func (q policyRead) writable(ctx context.Context, target readTarget) error {
	return q.checkRepository(ctx, target, true)
}
func (q policyRead) checkRepository(ctx context.Context, target readTarget, write bool) error {
	var owner int64
	var name, full, branch string
	var archived, disabled bool
	if e := q.row(ctx, repoQuery, q.repo).Scan(&owner, &name, &full, &branch, &archived, &disabled); e != nil {
		return e
	}
	if owner != target.owner || name != target.name || full != "owner-"+target.space+"/"+name {
		return errState
	}
	if disabled || write && archived {
		return gateway.ErrDenied
	}
	return nil
}

func (target *refTarget) apply(ctx context.Context, op *gateway.Operation, r gateway.RESTRequest, repo *gitstore.RepoSession, s *gateway.Server, b pb.Drive9GitBackendClient) (int, any, error) {
	st := op.Start()
	k := scope{st.Scope.TenantId, st.Scope.FsId}
	err := target.store.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		return (policyRead{tx, k, target.id}).writable(ctx, target.readTarget)
	})
	if err != nil {
		return refStatus(err), nil, nil
	}
	body, code, err := op.ReadRESTBody()
	if err != nil || code != 0 {
		return code, nil, err
	}
	if code = target.prepare(ctx, repo, st.HttpRequest.Method, r.Branch, body); code != 0 {
		return code, nil, nil
	}
	ok, err := op.PublishRESTRef(ctx, target.update, s, b)
	if err != nil {
		return refStatus(err), nil, nil
	}
	if !ok {
		return 422, nil, nil
	}
	if st.HttpRequest.Method == "DELETE" {
		return 204, nil, nil
	}
	code = 200
	if st.HttpRequest.Method == "POST" {
		code = 201
	}
	return code, refJSON(target.update.Ref, target.update.New), nil
}

func refStatus(err error) int {
	if errors.Is(err, context.DeadlineExceeded) {
		return 503
	}
	return gateway.RESTStatus(err)
}

func (t *refTarget) prepare(ctx context.Context, repo *gitstore.RepoSession, method, branch string, body []byte) int {
	edit := refEdit{branch: branch}
	var code int
	if method != "DELETE" {
		edit, code = refInput(method, branch, body)
		if code == 400 || method == "POST" && code != 0 {
			return code
		}
		if code != 0 {
			edit.branch = branch
		}
	}
	old, err := repo.HeadSHA(ctx, edit.branch)
	if errors.Is(err, plumbing.ErrReferenceNotFound) {
		if method != "POST" {
			return 404
		}
		old = zeroOID
	} else if err != nil {
		return 503
	} else if method == "POST" {
		return 422
	}
	if code != 0 {
		return code
	}
	force := method == "DELETE"
	if !force {
		ff, e := repo.FastForward(ctx, plumbing.NewHash(old), edit.target)
		if errors.Is(e, plumbing.ErrObjectNotFound) {
			return 422
		}
		if e != nil && !errors.Is(e, gitstore.ErrAncestryLimit) {
			return 503
		}
		if !ff && !edit.force {
			return 422
		}
		force = !ff
	}
	t.update = receive.Update{Ref: "refs/heads/" + edit.branch, Old: old, New: edit.target.String()}
	t.force = force
	return 0
}
