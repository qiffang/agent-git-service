package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// RecoverySource reauthorizes a durable work item and loads the exact
// publication submitted to Drive9, including any non-atomic subset.
// The client must be pinned to the configured regional mTLS endpoint.
type RecoverySource interface {
	PendingPublication(context.Context) (*pb.QueryOperationResultRequest, receive.Intent, error)
}

type bindingCredentials struct{ token, binding, signature string }

func (c bindingCredentials) RequireTransportSecurity() bool { return true }
func (c bindingCredentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + c.token, "x-drive9-ags-binding": c.binding, "x-drive9-ags-signature": c.signature}, nil
}

func (s *Server) credentials(binding string) bindingCredentials {
	mac := hmac.New(sha256.New, s.key)
	mac.Write([]byte(binding))
	return bindingCredentials{s.token, binding, hex.EncodeToString(mac.Sum(nil))}
}

// Recover queries a single durable result. It never retries a publication.
// A nil map and nil error denotes a confirmed abort. Any error keeps the
// pending record and its write fence intact.
func (s *Server) Recover(ctx context.Context, source RecoverySource, client pb.Drive9GitBackendClient) (map[string]bool, error) {
	if source == nil || client == nil || ctx.Err() != nil {
		return nil, receive.ErrUnknown
	}
	req, i, e := source.PendingPublication(ctx)
	if e != nil || req == nil || !clean(req.TenantId) || !clean(req.FsId) || !clean(req.OpId) || req.FsGeneration < 1 || len(i.Updates) == 0 || len(i.Updates) > 4096 {
		return nil, receive.ErrUnknown
	}
	binding := fmt.Sprintf("result|%s|%s|%s|%d", req.OpId, req.TenantId, req.FsId, req.FsGeneration)
	ctx = metadata.NewOutgoingContext(ctx, nil)
	result, e := client.QueryOperationResult(ctx, req, grpc.PerRPCCredentials(s.credentials(binding)))
	if e != nil || ctx.Err() != nil || result == nil || result.ErrorCode != "" {
		return nil, receive.ErrUnknown
	}
	switch result.Outcome {
	case pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED:
		return validateRefs(i, result.RefStatuses)
	case pb.OperationOutcome_OPERATION_OUTCOME_ABORTED:
		if len(result.RefStatuses) == 0 {
			return nil, nil
		}
	}
	return nil, receive.ErrUnknown
}
