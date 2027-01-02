package gateway

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type policyClient struct {
	pb.Drive9GitBackendClient
	t      *testing.T
	calls  int
	result *pb.CoordinateAuthEpochResponse
	err    error
}

func (c *policyClient) CoordinateAuthEpoch(ctx context.Context, r *pb.CoordinateAuthEpochRequest, opts ...grpc.CallOption) (*pb.CoordinateAuthEpochResponse, error) {
	c.calls++
	deadline, ok := ctx.Deadline()
	incoming, _ := metadata.FromOutgoingContext(ctx)
	if !ok || time.Until(deadline) > 5*time.Second || len(incoming) > 0 || !r.BumpDataEpoch || r.BumpMetaEpoch || r.MarkFsDeleted || r.ChangeId != "policy:o" || r.TenantId != "t" || r.FsId != "ws" || r.FsGeneration != 3 {
		c.t.Fatal("unexpected request")
	}
	md, err := opts[0].(grpc.PerRPCCredsCallOption).Creds.GetRequestMetadata(ctx)
	if err != nil || md["x-drive9-ags-binding"] != "data_epoch|policy:o|t|ws|3" {
		c.t.Fatal("unexpected binding")
	}
	return c.result, c.err
}

func TestCoordinatePolicy(t *testing.T) {
	s, _, _, _ := setup(t, func(context.Context, *Operation) error { return nil })
	ctx := metadata.AppendToOutgoingContext(t.Context(), "unrelated", "x")
	c := &policyClient{t: t}
	for _, id := range []string{"o", "policy:", "policy:create:o", "policy:a|b"} {
		if _, err := s.CoordinatePolicy(ctx, c, "t", "ws", 3, id); !errors.Is(err, ErrProtocol) {
			t.Fatal(id, err)
		}
	}
	if c.calls != 0 {
		t.Fatal("unexpected call")
	}
	for _, out := range []*pb.CoordinateAuthEpochResponse{nil, {}, {DataAuthEpoch: 7}, {FsDeleted: true}} {
		c.result = out
		got, err := s.CoordinatePolicy(ctx, c, "t", "ws", 3, "policy:o")
		if (err == nil) != (out.GetFsDeleted() || out.GetDataAuthEpoch() > 0) || err == nil && got != out {
			t.Fatal(got, err)
		}
	}
	c.err = context.DeadlineExceeded
	if _, err := s.CoordinatePolicy(ctx, c, "t", "ws", 3, "policy:o"); !errors.Is(err, c.err) {
		t.Fatal(err)
	}
}
