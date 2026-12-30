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
