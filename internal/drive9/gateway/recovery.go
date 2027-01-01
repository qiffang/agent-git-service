package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// CreationSource reauthorizes and loads the original operation ID from
// the durable reservation, never from the retrying HTTP request.
type CreationSource interface {
	PendingCreation(context.Context) (*pb.QueryOperationResultRequest, error)
}

// RecoverCreation only resolves the data-plane outcome. The caller must
// condition the metadata transition on the same pending operation and K.
// A confirmed abort permits a new attempt with the same repository ID.
func (s *Server) RecoverCreation(ctx context.Context, source CreationSource, client pb.Drive9GitBackendClient) (pb.OperationOutcome, error) {
	const unknown = pb.OperationOutcome_OPERATION_OUTCOME_UNKNOWN
	if source == nil || client == nil || ctx.Err() != nil {
		return unknown, receive.ErrUnknown
	}
	req, e := source.PendingCreation(ctx)
	if e != nil || !strings.HasPrefix(req.GetOpId(), createPrefix) || !parentID(strings.TrimPrefix(req.GetOpId(), createPrefix)) || len(req.OpId) > 128 {
		return unknown, receive.ErrUnknown
	}
	result, e := s.queryResult(ctx, req, client)
	if e != nil {
		return unknown, e
	}
	if len(result.RefStatuses) != 0 {
		return unknown, receive.ErrUnknown
	}
	switch result.Outcome {
	case pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED, pb.OperationOutcome_OPERATION_OUTCOME_ABORTED:
		return result.Outcome, nil
	default:
		return unknown, receive.ErrUnknown
	}
}

var ErrOperationExpired = errors.New("operation result expired")

func (s *Server) queryResult(ctx context.Context, req *pb.QueryOperationResultRequest, client pb.Drive9GitBackendClient) (*pb.QueryOperationResultResponse, error) {
	if ctx.Err() != nil || req == nil || !clean(req.TenantId) || !clean(req.FsId) || !clean(req.OpId) || req.FsGeneration < 1 {
		return nil, receive.ErrUnknown
	}
	binding := fmt.Sprintf("result|%s|%s|%s|%d", req.OpId, req.TenantId, req.FsId, req.FsGeneration)
	ctx = metadata.NewOutgoingContext(ctx, nil)
	result, e := client.QueryOperationResult(ctx, req, grpc.PerRPCCredentials(s.credentials(binding)))
	if e != nil || ctx.Err() != nil || result == nil {
		return nil, receive.ErrUnknown
	}
	if result.ErrorCode == "ERR_OPERATION_EXPIRED" && result.Outcome == pb.OperationOutcome_OPERATION_OUTCOME_UNKNOWN && len(result.RefStatuses) == 0 {
		return nil, ErrOperationExpired
	}
	if result.ErrorCode != "" {
		return nil, receive.ErrUnknown
	}
	return result, nil
}

// MergeSource loads the pending operation, short base branch and intended
// commit from the authorized repository's durable pull request.
type MergeSource interface {
	PendingMerge(context.Context) (*pb.QueryOperationResultRequest, string, string, error)
}

// RecoverMerge returns the confirmed merge SHA. Only an empty SHA with
// no error allows the caller to clear the fence and retry the merge.
func (s *Server) RecoverMerge(ctx context.Context, source MergeSource, client pb.Drive9GitBackendClient) (string, error) {
	if source == nil || client == nil || ctx.Err() != nil {
		return "", receive.ErrUnknown
	}
	req, base, expected, err := source.PendingMerge(ctx)
	if err != nil || !parentID(req.GetOpId()) || !ValidShortBranch(base) {
		return "", receive.ErrUnknown
	}
	result, err := s.queryResult(ctx, req, client)
	if err != nil {
		return "", err
	}
	refs := result.RefStatuses
	switch result.Outcome {
	case pb.OperationOutcome_OPERATION_OUTCOME_ABORTED:
		if len(refs) == 0 {
			return "", nil
		}
	case pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED:
		if len(refs) != 1 || !refs[0].GetOk() || refs[0].RefName != "refs/heads/"+base {
			return "", receive.ErrUnknown
		}
		sha := refs[0].CommittedOid
		if mergeOID(sha) && sha == expected {
			return sha, nil
		}
	}
	return "", receive.ErrUnknown
}

func mergeOID(sha string) bool {
	return len(sha) == 40 && sha != "0000000000000000000000000000000000000000" && strings.Trim(sha, "0123456789abcdef") == ""
}
