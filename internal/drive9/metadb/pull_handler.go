package metadb

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/gitstore"
)

// One admitted request, one primary bind. No filesystem or outcome RPCs
// run inside a metadata transaction.
type pullRequest struct {
	readTarget
	store   *Store
	st      *pb.SessionStart
	epoch   uint64
	route   gateway.RESTRequest
	server  *gateway.Server
	backend pb.Drive9GitBackendClient
	repo    *gitstore.RepoSession
	staged  pull
	fresh   bool
}

func (t *pullRequest) ResolveRepository(_ context.Context, st *pb.SessionStart, epoch uint64, slot pb.RepoSlot) (*pb.BindRepoRequest, error) {
	r, err := gateway.RESTSession(st)
	if err != nil || !r.Pull() || r != t.route || slot != pb.RepoSlot_REPO_SLOT_PRIMARY || t.space != st.Principal.Space || r.Repo != t.name || t.id <= 0 || epoch != t.epoch {
		return nil, gateway.ErrDenied
	}
	mode := pb.AccessMode_ACCESS_MODE_READ_ONLY
	if st.HttpRequest.Method != "GET" {
		mode = pb.AccessMode_ACCESS_MODE_READ_WRITE
	}
	return &pb.BindRepoRequest{Slot: slot, Space: t.space, RepoName: t.name, RepoId: strconv.FormatInt(t.id, 10), Mode: mode}, nil
}

func (a *Authority) servePull(ctx context.Context, op *gateway.Operation, r gateway.RESTRequest, s *gateway.Server, b pb.Drive9GitBackendClient) error {
	st := op.Start()
	t := &pullRequest{store: a.Store, st: st, epoch: op.MetaAuthEpoch(), route: r, server: s, backend: b}
	k := scope{st.Scope.TenantId, st.Scope.FsId}
	err := a.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		var e error
		t.readTarget, e = (policyRead{tx: tx, k: k}).readTarget(ctx, st, r)
		return e
	})
	if err != nil {
		return op.RespondREST(refStatus(err), nil)
	}
	t.repo, err = op.Repository(ctx, t, pb.RepoSlot_REPO_SLOT_PRIMARY)
	if err != nil {
		return op.RespondREST(refStatus(err), nil)
	}
	code, value, err := t.handle(ctx, op)
	if e := t.repo.Close(); e != nil {
		return e
	}
	if err != nil {
		return err
	}
	return op.RespondREST(code, value)
}

func (t *pullRequest) transaction(ctx context.Context, fn func(context.Context, policyRead) error) error {
	st := t.st
	k := scope{st.Scope.TenantId, st.Scope.FsId}
	return t.store.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		q := policyRead{tx, k, t.id}
		v, e := readState(q.row(ctx, lockGate, shardFor(st.OpId)))
		if e != nil {
			return e
		}
		if st.Limits.DeadlineUnixMs <= time.Now().UnixMilli() {
			return context.DeadlineExceeded
		}
		if v.deleted || v.generation != st.Scope.FsGeneration || uint64(v.epoch) != t.epoch {
			return gateway.ErrDenied
		}
		if err := q.checkRepository(ctx, t.readTarget, st.HttpRequest.Method != "GET"); err != nil {
			return err
		}
		return fn(ctx, q)
	})
}

func (t *pullRequest) handle(ctx context.Context, op *gateway.Operation) (int, any, error) {
	h := t.st.HttpRequest
	var p pull
	var list []pull
	code := 0
	err := t.transaction(ctx, func(ctx context.Context, q policyRead) error {
		if h.Method == "POST" {
			return nil
		}
		var e error
		if t.route.Number != 0 {
			p, e = readPull(q.row(ctx, pullByNumber, t.id, t.route.Number))
			if errors.Is(e, sql.ErrNoRows) {
				return gateway.ErrNotFound
			}
			return e
		}
		page, status := parsePullPage(h.RawQuery)
		if status != 0 {
			code = status
			return nil
		}
		list, e = q.pulls(ctx, page)
		return e
	})
	if err != nil {
		return refStatus(err), nil, nil
	}
	if code != 0 {
		return code, nil, nil
	}
	if list != nil {
		return 200, list, nil
	}
	if h.Method == "POST" {
		body, status, e := op.ReadRESTBody()
		if e != nil || status != 0 {
			return status, nil, e
		}
		in, status := parsePull(body, "owner-"+t.space, t.name)
		if status != 0 {
			return status, nil, nil
		}
		return t.create(ctx, in)
	}
	if p.pending != "" {
		old := p.pending
		p, err = t.recover(ctx, p)
		if err != nil {
			return 503, nil, nil
		}
		if h.Method == "PUT" && old == t.st.OpId {
			if p.Merged {
				return mergeResponse(p)
			}
			return 405, nil, nil
		}
	}
	if h.Method == "PUT" {
		if p.State != "open" || p.Merged {
			return 405, nil, nil
		}
		body, status, e := op.ReadRESTBody()
		if e != nil || status != 0 {
			return status, nil, e
		}
		in, status := parseMerge(body)
		if status != 0 {
			return status, nil, nil
		}
		return t.merge(ctx, op, p, in)
	}
	if p.State == "open" && p.refresh(ctx, t.repo, true) != nil {
		return 503, nil, nil
	}
	return 200, p, nil
}

func (t *pullRequest) create(ctx context.Context, in pullInput) (int, any, error) {
	p := pull{State: "open", Title: in.Title, Body: in.Body, Head: pullRef{Ref: in.Head}, Base: pullRef{Ref: in.Base}}
	if err := p.refresh(ctx, t.repo, false); err != nil {
		if errors.Is(err, plumbing.ErrReferenceNotFound) || errors.Is(err, plumbing.ErrObjectNotFound) || errors.Is(err, plumbing.ErrInvalidType) {
			return 422, nil, nil
		}
		return 503, nil, nil
	}
	sub, err := localSubject(t.st)
	if err != nil {
		return 403, nil, nil
	}
	for attempt := 0; attempt < 2; attempt++ {
		var got pull
		err = t.transaction(ctx, func(ctx context.Context, q policyRead) error {
			var uid int64
			if e := q.row(ctx, mapping, sub.Type, sub.ID, t.st.Scope.FsGeneration).Scan(&uid); e != nil {
				return e
			}
			var e error
			got, e = q.createPull(ctx, p, uid, time.Now().UnixMilli())
			return e
		})
		if err == nil {
			return 201, got, nil
		}
		if !errors.Is(err, errDuplicatePull) {
			return refStatus(err), nil, nil
		}
		if got.pending == "" {
			return 422, nil, nil
		}
		if attempt != 0 {
			return 503, nil, nil
		}
		resolved, e := t.recover(ctx, got)
		if e != nil {
			return 503, nil, nil
		}
		if !resolved.Merged {
			return 422, nil, nil
		}
	}
	return 503, nil, nil
}
