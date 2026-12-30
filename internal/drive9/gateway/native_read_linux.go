package gateway

import (
	"context"

	"github.com/ngaut/agent-git-service/internal/drive9/native"
)

// ReadHTTP handles Smart HTTP discovery and upload-pack on an already
// authorized repository. The caller supplies one fresh resource group.
func (op *Operation) ReadHTTP(ctx context.Context, pool *native.Pool, group native.Group, limits ReadLimits) error {
	return op.readHTTP(ctx, pool, group, limits, native.RunRead)
}

// PushHTTP owns the primary binding and releases it before forwarding any
// status. BodyBytes limits only unknown-length requests. Known lengths
// stream under the negotiated MaxPushBytes limit.
func (op *Operation) PushHTTP(ctx context.Context, policy RepositoryPolicy, pool *native.Pool, group native.Group, limits ReadLimits) error {
	return op.pushHTTP(ctx, policy, pool, group, limits, native.RunPush)
}
