package gateway

import (
	"context"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

// PublishRESTRef leaves the response stream open for a single signed
// outcome lookup. Never resend a publication with an uncertain result.
func (op *Operation) PublishRESTRef(ctx context.Context, u receive.Update, s *Server, b pb.Drive9GitBackendClient) (bool, error) {
	route, err := RESTSession(op.start)
	if err != nil || !route.RefWrite() {
		return false, ErrDenied
	}
	op.mux.bindMu.Lock()
	r := op.mux.bound[pb.RepoSlot_REPO_SLOT_PRIMARY]
	op.mux.bindMu.Unlock()
	if r == nil || !r.writable {
		return false, ErrDenied
	}
	intent := receive.Intent{Atomic: true, Updates: []receive.Update{u}}
	plan, err := r.planRefs(ctx, intent, "go_commit")
	if err != nil {
		return false, err
	}
	if len(plan.Updates) == 0 {
		return false, nil
	}
	if u.Old == u.New {
		return true, nil
	}
	res, err := r.call(ctx, &pb.FsRequest{Op: &pb.FsRequest_PublishRefs{PublishRefs: plan}})
	if err != nil || res == nil {
		return false, receive.ErrUnknown
	}
	refs := res.RefStatuses
	if res.ErrorCode == "ERR_COMMIT_UNKNOWN" {
		st := op.start
		if s == nil || b == nil || !parentID(st.OpId) {
			return false, receive.ErrUnknown
		}
		result, e := s.queryResult(ctx, &pb.QueryOperationResultRequest{TenantId: st.Scope.TenantId, FsId: st.Scope.FsId, FsGeneration: st.Scope.FsGeneration, OpId: st.OpId}, b)
		if e != nil {
			return false, e
		}
		switch result.Outcome {
		case pb.OperationOutcome_OPERATION_OUTCOME_ABORTED:
			return false, nil
		case pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED:
			refs = result.RefStatuses
		default:
			return false, receive.ErrUnknown
		}
	} else if res.Errno != 0 || res.ErrorCode != "" || res.Outcome != pb.OperationOutcome_OPERATION_OUTCOME_UNSPECIFIED && res.Outcome != pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED {
		return false, receive.ErrUnknown
	}
	statuses, err := validateRefs(intent, refs)
	return statuses[u.Ref], err
}

// PublicationStarted reports whether Send could have reached Drive9.
// Only inspect it after the synchronous publication attempt returns.
func (op *Operation) PublicationStarted() bool { return op.mux.publishStarted.Load() }

// PublishMerge submits once. The caller owns the durable fence and the
// per-request recovery budget, including any earlier operation it resolved.
func (op *Operation) PublishMerge(ctx context.Context, u receive.Update) (bool, error) {
	intent := receive.Intent{Atomic: true, Updates: []receive.Update{u}}
	if !validPublicationSource(op.start, "merge", intent) {
		return false, ErrDenied
	}
	op.mux.bindMu.Lock()
	r := op.mux.bound[pb.RepoSlot_REPO_SLOT_PRIMARY]
	op.mux.bindMu.Unlock()
	if r == nil || !r.writable {
		return false, ErrDenied
	}
	plan, err := r.planRefs(ctx, intent, "merge")
	if err != nil {
		return false, err
	}
	if len(plan.Updates) != 1 || plan.Updates[0].AllowNonFf {
		return false, ErrDenied
	}
	res, err := r.call(ctx, &pb.FsRequest{Op: &pb.FsRequest_PublishRefs{PublishRefs: plan}})
	if err != nil || res == nil || res.Errno != 0 || res.ErrorCode != "" {
		return false, receive.ErrUnknown
	}
	statuses, err := validateRefs(intent, res.RefStatuses)
	if err != nil {
		return false, err
	}
	ok := statuses[u.Ref]
	switch res.Outcome {
	case pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED:
		if !ok {
			return false, receive.ErrUnknown
		}
	case pb.OperationOutcome_OPERATION_OUTCOME_ABORTED:
		if ok {
			return false, receive.ErrUnknown
		}
	case pb.OperationOutcome_OPERATION_OUTCOME_UNSPECIFIED:
	default:
		return false, receive.ErrUnknown
	}
	return ok, nil
}
