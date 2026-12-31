package gateway

import (
	"context"
	"fmt"
	"strings"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// CoordinatePolicy signs only a policy data-epoch bump. Foreground and
// durable retries must use the same persisted change ID.
func (s *Server) CoordinatePolicy(ctx context.Context, client pb.Drive9GitBackendClient, tenant, fs string, gen int64, id string) (*pb.CoordinateAuthEpochResponse, error) {
	parent, ok := strings.CutPrefix(id, "policy:")
	if s == nil || client == nil || !ok || !parentID(parent) || !clean(tenant) || !clean(fs) || len(tenant) > 255 || len(fs) > 255 || gen < 1 {
		return nil, ErrProtocol
	}
	ctx, cancel := context.WithTimeout(metadata.NewOutgoingContext(ctx, nil), 5*time.Second)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	req := &pb.CoordinateAuthEpochRequest{TenantId: tenant, FsId: fs, FsGeneration: gen, ChangeId: id, BumpDataEpoch: true}
	binding := fmt.Sprintf("data_epoch|%s|%s|%s|%d", id, tenant, fs, gen)
	result, err := client.CoordinateAuthEpoch(ctx, req, grpc.PerRPCCredentials(s.credentials(binding)))
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if result == nil || !result.FsDeleted && result.DataAuthEpoch == 0 {
		return nil, ErrProtocol
	}
	return result, nil
}
