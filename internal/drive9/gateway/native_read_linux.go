package gateway

import (
	"context"
	"os"

	"github.com/ngaut/agent-git-service/internal/drive9/native"
)

// ReadHTTP handles Smart HTTP discovery and upload-pack on a primary repository
// bound after admission. The caller supplies one fresh resource group.
func (op *Operation) ReadHTTP(ctx context.Context, pool *native.Pool, parent *os.File, base native.Group, limits ReadLimits, open ReadBinding) error {
	group, err := pool.Supervise(parent, base)
	if err != nil {
		return err
	}
	return op.readHTTP(ctx, pool, group, limits, open, group.RunRead)
}

// PushHTTP owns the primary binding and releases it before forwarding any
// status. BodyBytes limits only unknown-length requests. Known lengths
// stream under the negotiated MaxPushBytes limit.
func (op *Operation) PushHTTP(ctx context.Context, policy RepositoryPolicy, pool *native.Pool, parent *os.File, base native.Group, limits ReadLimits) error {
	group, err := pool.Supervise(parent, base)
	if err != nil {
		return err
	}
	return op.pushHTTP(ctx, policy, pool, group, limits, group.RunPush)
}
