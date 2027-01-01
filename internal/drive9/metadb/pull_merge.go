package metadb

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"github.com/ngaut/agent-git-service/internal/gitstore"
)

type pendingPull struct {
	st *pb.SessionStart
	p  pull
}

func (s pendingPull) PendingMerge(context.Context) (*pb.QueryOperationResultRequest, string, string, error) {
	k := s.st.Scope
	return &pb.QueryOperationResultRequest{TenantId: k.TenantId, FsId: k.FsId, FsGeneration: k.FsGeneration, OpId: s.p.pending}, s.p.Base.Ref, s.p.merge, nil
}

// Only the request that staged this exact tuple can undo it before dispatch.
// A revoked caller cannot use this transaction to publish or change a PR.
func (t *pullRequest) clearUnsent(ctx context.Context) error {
	p, st := t.staged, t.st
	if p.pending == "" || p.pending != st.OpId || p.Number != t.route.Number {
		return errState
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	k := scope{st.Scope.TenantId, st.Scope.FsId}
	return t.store.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		q := policyRead{tx, k, t.id}
		v, err := readState(q.row(ctx, lockGate, shardFor(st.OpId)))
		if err != nil {
			return err
		}
		if v.deleted || v.generation != st.Scope.FsGeneration {
			return errState
		}
		_, err = q.resolve(ctx, p, false, time.Now().UnixMilli())
		if !errors.Is(err, errState) {
			return err
		}
		current, err := readPull(q.row(ctx, pullByNumber, t.id, p.Number))
		if err != nil {
			return err
		}
		if current.pending == st.OpId {
			return errState
		}
		return nil
	})
}

func (t *pullRequest) resolve(ctx context.Context, p pull, committed bool) (pull, error) {
	var result pull
	err := t.transaction(ctx, func(ctx context.Context, q policyRead) error {
		var e error
		result, e = q.resolve(ctx, p, committed, time.Now().UnixMilli())
		return e
	})
	return result, err
}

func (t *pullRequest) recover(ctx context.Context, p pull) (pull, error) {
	sha, err := t.server.RecoverMerge(ctx, pendingPull{t.st, p}, t.backend)
	if errors.Is(err, gateway.ErrOperationExpired) {
		base, e := t.repo.HeadSHA(ctx, p.Base.Ref)
		if errors.Is(e, plumbing.ErrReferenceNotFound) {
			return t.resolve(ctx, p, false)
		}
		if e != nil {
			return pull{}, e
		}
		merged, e := t.repo.FastForward(ctx, plumbing.NewHash(p.merge), plumbing.NewHash(base))
		if e != nil {
			return pull{}, e
		}
		return t.resolve(ctx, p, merged)
	}
	if err != nil {
		return pull{}, err
	}
	return t.resolve(ctx, p, sha != "")
}

func mergeResponse(p pull) (int, any, error) {
	return 200, map[string]any{"sha": p.MergeSHA, "merged": true, "message": "Pull Request successfully merged"}, nil
}

var errMergePolicy = errors.New("merge rejected by policy")

func (t *pullRequest) checkMerge(ctx context.Context, q policyRead, p pull) (string, error) {
	sub, err := localSubject(t.st)
	if err != nil {
		return "", err
	}
	a, f, err := q.loadActor(ctx, sub, gateway.SmartRequest{Space: t.space, Repo: t.name, Receive: true}, t.st.Scope.FsGeneration)
	if err != nil {
		return "", err
	}
	ok, err := q.mergeAllowed(ctx, a, f, p.Base.Ref, p.head, t.fresh)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", errMergePolicy
	}
	return a.login, nil
}

func (t *pullRequest) AuthorizeRefs(ctx context.Context, st *pb.SessionStart, epoch uint64, id, source string, updates []receive.Update) (map[receive.Update]gateway.RefDecision, error) {
	req, err := t.ResolveRepository(ctx, st, epoch, pb.RepoSlot_REPO_SLOT_PRIMARY)
	p := t.staged
	u := p.update()
	if err != nil || st.HttpRequest.Method != "PUT" || id != req.RepoId || source != "merge" || st.OpId != p.pending || t.route.Number != p.Number || len(updates) != 1 || updates[0] != u {
		return nil, gateway.ErrDenied
	}
	err = t.transaction(ctx, func(ctx context.Context, q policyRead) error {
		current, e := readPull(q.row(ctx, pullByNumber, t.id, p.Number))
		if e != nil {
			return e
		}
		if current != p {
			return errState
		}
		_, e = t.checkMerge(ctx, q, p)
		return e
	})
	if err != nil {
		return nil, err
	}
	return map[receive.Update]gateway.RefDecision{u: gateway.RequireFastForward}, nil
}
func (p pull) update() receive.Update {
	return receive.Update{Ref: "refs/heads/" + p.Base.Ref, Old: p.base, New: p.merge}
}

func (t *pullRequest) merge(ctx context.Context, op *gateway.Operation, p pull, in mergeInput) (int, any, error) {
	live := p
	if err := live.refresh(ctx, t.repo, false); err != nil {
		if errors.Is(err, plumbing.ErrReferenceNotFound) || errors.Is(err, plumbing.ErrObjectNotFound) || errors.Is(err, plumbing.ErrInvalidType) {
			return 405, nil, nil
		}
		return 503, nil, nil
	}
	p.head, p.base = live.Head.SHA, live.Base.SHA
	head, base := plumbing.NewHash(p.head), plumbing.NewHash(p.base)
	behind, err := t.repo.FastForward(ctx, head, base)
	if behind || errors.Is(err, gitstore.ErrAncestryLimit) {
		return 405, nil, nil
	}
	if err != nil {
		return 503, nil, nil
	}
	if in.SHA != nil && *in.SHA != p.head {
		return 409, nil, nil
	}
	t.fresh, err = t.repo.FastForward(ctx, base, head)
	if errors.Is(err, gitstore.ErrAncestryLimit) {
		return 405, nil, nil
	}
	if err != nil {
		return 503, nil, nil
	}
	var login string
	err = t.transaction(ctx, func(ctx context.Context, q policyRead) error {
		var e error
		login, e = t.checkMerge(ctx, q, p)
		return e
	})
	if errors.Is(err, errMergePolicy) {
		return 405, nil, nil
	}
	if err != nil {
		return refStatus(err), nil, nil
	}
	sig := object.Signature{Name: login, Email: login + "@users.noreply.drive9.local", When: time.Now().UTC()}
	hash, err := t.repo.PrepareMerge(ctx, base, head, sig, in.message(p))
	switch {
	case errors.Is(err, gitstore.ErrNothingToMerge), errors.Is(err, gitstore.ErrMultipleMergeBases), errors.Is(err, gitstore.ErrAncestryLimit), errors.Is(err, gitstore.ErrSessionTreeLimit), errors.Is(err, gitstore.ErrSessionMergeConflict):
		return 405, nil, nil
	case err != nil:
		return 503, nil, nil
	}
	p.pending, p.merge = t.st.OpId, hash.String()
	if err = t.transaction(ctx, func(ctx context.Context, q policyRead) error { return q.stage(ctx, p, time.Now().UnixMilli()) }); err != nil {
		return refStatus(err), nil, nil
	}
	t.staged = p
	ok, publishErr := op.PublishMerge(ctx, p.update())
	if !op.PublicationStarted() {
		if t.clearUnsent(ctx) != nil || publishErr == nil || t.st.Limits.DeadlineUnixMs <= time.Now().UnixMilli() {
			return 503, nil, nil
		}
		if errors.Is(publishErr, errMergePolicy) {
			return 405, nil, nil
		}
		return refStatus(publishErr), nil, nil
	}
	var result pull
	if publishErr != nil {
		result, err = t.recover(ctx, p)
	} else {
		result, err = t.resolve(ctx, p, ok)
	}
	if err != nil {
		return 503, nil, nil
	}

	if !result.Merged {
		return 405, nil, nil
	}
	return mergeResponse(result)
}
