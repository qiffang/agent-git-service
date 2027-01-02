package gateway

import (
	"context"
	"fmt"
	"strings"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ValidInitialization separates activation setup from deletion retries.
func ValidInitialization(r *pb.InitializeWorkspaceRequest) bool {
	if r == nil || r.FsGeneration < 1 || r.InitGeneration < 1 {
		return false
	}
	for _, id := range []string{r.ChangeId, r.TenantId, r.FsId} {
		if !clean(id) || len(id) > 255 {
			return false
		}
	}
	if r.TombstoneOnly {
		op, ok := strings.CutPrefix(r.ChangeId, "tombstone:")
		return ok && op != ""
	}
	return r.ChangeId == fmt.Sprintf("init:%d:%d", r.FsGeneration, r.InitGeneration)
}

func (s *Server) InitializeWorkspace(ctx context.Context, r *pb.InitializeWorkspaceRequest) (*pb.InitializeWorkspaceResponse, error) {
	if !ValidInitialization(r) {
		return nil, status.Error(codes.InvalidArgument, "invalid initialization")
	}
	tomb := 0
	if r.TombstoneOnly {
		tomb = 1
	}
	if !s.authenticated(ctx, fmt.Sprintf("init|%s|%s|%s|%d|%d|%d", r.ChangeId, r.TenantId, r.FsId, r.FsGeneration, r.InitGeneration, tomb)) {
		return nil, status.Error(codes.PermissionDenied, "initialization rejected")
	}
	v, e := s.authority.Initialize(ctx, r)
	if e != nil || v.GetMetaAuthEpoch() == 0 || v.InitGeneration < r.InitGeneration || v.InitGeneration > r.InitGeneration && !r.TombstoneOnly || r.TombstoneOnly && !v.FsDeleted {
		return nil, status.Error(codes.Unavailable, "initialization unconfirmed")
	}
	return v, nil
}
