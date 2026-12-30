package metadb

import (
	"context"
	"io"
	"os"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
)

// SmartHTTP dispatches one admitted operation. The server and backend are
// used for signed creation recovery. The caller supplies a fresh base group.
func (a *Authority) SmartHTTP(ctx context.Context, op *gateway.Operation, server *gateway.Server, backend pb.Drive9GitBackendClient, pool *native.Pool, parent *os.File, base native.Group, limits gateway.ReadLimits) error {
	if a == nil || op == nil {
		return errState
	}
	route, err := gateway.ParseSmart(op.Start())
	if err != nil {
		return err
	}
	if route.Receive && !route.Discovery {
		return op.PushHTTP(ctx, a, pool, parent, base, limits)
	}
	return op.ReadHTTP(ctx, pool, parent, base, limits, func(active context.Context) (io.Closer, error) {
		return a.openSmartRead(active, op, server, backend)
	})
}
