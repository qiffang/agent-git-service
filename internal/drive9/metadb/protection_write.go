package metadb

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"strings"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type protectionTarget struct{ readTarget }

func (t protectionTarget) ResolveRepository(_ context.Context, s *pb.SessionStart, _ uint64, slot pb.RepoSlot) (*pb.BindRepoRequest, error) {
	r, err := gateway.RESTSession(s)
	if err != nil || !r.ProtectionWrite() || slot != pb.RepoSlot_REPO_SLOT_PRIMARY || t.space != s.Principal.Space || r.Repo != t.name || t.id <= 0 {
		return nil, gateway.ErrDenied
	}
	return &pb.BindRepoRequest{Slot: slot, Space: t.space, RepoName: t.name, RepoId: strconv.FormatInt(t.id, 10), Mode: pb.AccessMode_ACCESS_MODE_READ_WRITE}, nil
}

func (j policyJob) coordinate(ctx context.Context, s *gateway.Server, b pb.Drive9GitBackendClient) string {
	resp, err := s.CoordinatePolicy(ctx, b, j.k.tenant, j.k.fs, j.generation, j.id)
	if err == nil {
		if resp.FsDeleted {
			return "terminal"
		}
		return "done"
	}
	if status.Code(err) == codes.FailedPrecondition && strings.HasPrefix(status.Convert(err).Message(), "ERR_SCOPE_TERMINAL:") {
		return "terminal"
	}
	return "pending"
}

func (s *Store) confirmPolicy(ctx context.Context, j policyJob, server *gateway.Server, backend pb.Drive9GitBackendClient) int {
	result := j.coordinate(ctx, server, backend)
	save, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	final, err := s.finishPolicy(save, j, result)
	if err != nil || final == "pending" {
		select {
		case s.wakeCh <- struct{}{}:
		default:
		}
		return 503
	}
	if final == "terminal" {
		return 403
	}
	return 200
}

func (a *Authority) writeProtection(ctx context.Context, op *gateway.Operation, r gateway.RESTRequest, server *gateway.Server, backend pb.Drive9GitBackendClient) error {
	st := op.Start()
	body, code, err := op.ReadRESTBody()
	if err != nil {
		return err
	}
	if code != 0 {
		return op.RespondREST(code, nil)
	}
	var replacement *protectionRow
	if st.HttpRequest.Method == "PUT" {
		row, code := protectionInput(body)
		if code != 0 {
			return op.RespondREST(code, nil)
		}
		replacement = &row
	}
	k := scope{st.Scope.TenantId, st.Scope.FsId}
	var target protectionTarget
	err = a.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		var e error
		target.readTarget, e = (policyRead{tx: tx, k: k}).readTarget(ctx, st, r)
		return e
	})
	if err != nil {
		return op.RespondREST(gateway.RESTStatus(err), nil)
	}
	repo, err := op.Repository(ctx, target, pb.RepoSlot_REPO_SLOT_PRIMARY)
	if err != nil {
		return op.RespondREST(gateway.RESTStatus(err), nil)
	}
	epoch := op.MetaAuthEpoch()
	err = a.commitProtection(ctx, st, epoch, target.readTarget, r.Branch, replacement)
	if err == nil && !op.AdvanceOwnPolicyEpoch(epoch, epoch+1) {
		err = errState
	}
	if closeErr := repo.Close(); closeErr != nil {
		return closeErr
	}
	if errors.Is(err, errPolicyConflict) {
		return op.RespondREST(409, nil)
	}
	if err != nil {
		return op.RespondREST(gateway.RESTStatus(err), nil)
	}
	job := policyJob{k, "policy:" + st.OpId, st.Scope.FsGeneration}
	if code = a.confirmPolicy(ctx, job, server, backend); code != 200 {
		return op.RespondREST(code, nil)
	}
	if replacement == nil {
		return op.RespondREST(204, nil)
	}
	return op.RespondREST(200, replacement.response())
}
