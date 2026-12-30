package gateway

import (
	"context"
	"errors"
	"io"
	"testing"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type recoveryFixture struct {
	pb.Drive9GitBackendClient
	t           *testing.T
	err, denied error
	calls       int
	out         *pb.QueryOperationResultResponse
}

func (f *recoveryFixture) PendingPublication(context.Context) (*pb.QueryOperationResultRequest, receive.Intent, error) {
	return &pb.QueryOperationResultRequest{TenantId: "t", FsId: "ws", FsGeneration: 2, OpId: "o"}, receive.Intent{Atomic: true, Updates: []receive.Update{{Ref: "a", New: "1"}, {Ref: "b", New: "2"}}}, f.denied
}
func (f *recoveryFixture) QueryOperationResult(ctx context.Context, q *pb.QueryOperationResultRequest, opts ...grpc.CallOption) (*pb.QueryOperationResultResponse, error) {
	f.calls++
	if md, _ := metadata.FromOutgoingContext(ctx); len(md) > 0 {
		f.t.Error("outgoing metadata inherited")
	}
	cred := opts[0].(grpc.PerRPCCredsCallOption).Creds
	md, e := cred.GetRequestMetadata(ctx)
	if cred.RequireTransportSecurity() || len(md) != 4 || md["authorization"] != "" || e != nil || md["x-drive9-ags-binding"] != "result|o|t|ws|2" || q.OpId != "o" || q.FsGeneration != 2 {
		f.t.Error("binding")
	}
	return f.out, f.err
}
func TestRecovery(t *testing.T) {
	for _, tc := range []string{"success", "abort", "authorization", "unavailable", "unknown", "mixed", "wrong ref", "wrong oid", "incomplete", "inconsistent abort"} {
		t.Run(tc, func(t *testing.T) {
			s, _, _, _ := setup(t, func(context.Context, *Operation) error { return nil })
			r := &pb.QueryOperationResultResponse{Outcome: pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED, RefStatuses: []*pb.RefPublishStatus{{RefName: "a", Ok: true, CommittedOid: "1"}, {RefName: "b", Ok: true, CommittedOid: "2"}}}
			f := &recoveryFixture{t: t, out: r}
			switch tc {
			case "abort":
				r.Outcome = pb.OperationOutcome_OPERATION_OUTCOME_ABORTED
				r.RefStatuses = nil
			case "authorization":
				f.denied = ErrProtocol
			case "unavailable":
				f.err = io.EOF
			case "unknown":
				r.Outcome = pb.OperationOutcome_OPERATION_OUTCOME_UNKNOWN
			case "mixed":
				r.RefStatuses[1].Ok = false
			case "wrong ref":
				r.RefStatuses[0].RefName = "c"
			case "wrong oid":
				r.RefStatuses[1].CommittedOid = "1"
			case "incomplete":
				r.RefStatuses = r.RefStatuses[:1]
			case "inconsistent abort":
				r.Outcome = pb.OperationOutcome_OPERATION_OUTCOME_ABORTED
			}
			ctx := metadata.AppendToOutgoingContext(t.Context(), "untrusted", "x")
			st, e := s.Recover(ctx, f, f)
			if tc == "authorization" && f.calls != 0 || tc != "authorization" && f.calls != 1 {
				t.Fatal(f.calls)
			}
			switch tc {
			case "success":
				if e != nil || !st["a"] || !st["b"] {
					t.Fatal(st, e)
				}
			case "abort":
				if st != nil || e != nil {
					t.Fatal(st, e)
				}
			default:
				if st != nil || !errors.Is(e, receive.ErrUnknown) {
					t.Fatal(st, e)
				}
			}
		})
	}
}
