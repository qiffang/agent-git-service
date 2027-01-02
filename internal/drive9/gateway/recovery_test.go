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
	creation    bool
	out         *pb.QueryOperationResultResponse
}

func (f *recoveryFixture) request() *pb.QueryOperationResultRequest {
	return &pb.QueryOperationResultRequest{TenantId: "t", FsId: "ws", FsGeneration: 2, OpId: "o"}
}
func (f *recoveryFixture) QueryOperationResult(ctx context.Context, q *pb.QueryOperationResultRequest, opts ...grpc.CallOption) (*pb.QueryOperationResultResponse, error) {
	f.calls++
	if md, _ := metadata.FromOutgoingContext(ctx); len(md) > 0 {
		f.t.Error("outgoing metadata inherited")
	}
	id := "o"
	if f.creation {
		id = "create:o"
	}
	cred := opts[0].(grpc.PerRPCCredsCallOption).Creds
	md, e := cred.GetRequestMetadata(ctx)
	if cred.RequireTransportSecurity() || len(md) != 4 || md["authorization"] != "" || e != nil || md["x-drive9-ags-binding"] != "result|"+id+"|t|ws|2" || q.OpId != id || q.FsGeneration != 2 {
		f.t.Error("binding")
	}
	return f.out, f.err
}

type creationFixture struct {
	*recoveryFixture
	req *pb.QueryOperationResultRequest
}

func (f creationFixture) PendingCreation(context.Context) (*pb.QueryOperationResultRequest, error) {
	return f.req, f.denied
}

func TestRecoverCreation(t *testing.T) {
	const (
		committed = pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED
		aborted   = pb.OperationOutcome_OPERATION_OUTCOME_ABORTED
		unknown   = pb.OperationOutcome_OPERATION_OUTCOME_UNKNOWN
	)
	for _, tc := range []string{"commit", "abort", "denied", "cancel", "bad scope", "parent", "nested", "unavailable", "nil", "error code", "ref statuses", "unknown", "unspecified"} {
		t.Run(tc, func(t *testing.T) {
			s, _, _, _ := setup(t, func(context.Context, *Operation) error { return nil })
			f := &recoveryFixture{t: t, out: &pb.QueryOperationResultResponse{Outcome: committed}}
			f.creation = true
			q := f.request()
			q.OpId = "create:o"
			ctx, cancel := context.WithCancel(metadata.AppendToOutgoingContext(t.Context(), "untrusted", "x"))
			defer cancel()
			want, calls := unknown, 1
			switch tc {
			case "commit":
				want = committed
			case "abort":
				f.out.Outcome = aborted
				want = aborted
			case "denied":
				f.denied = ErrDenied
				calls = 0
			case "cancel":
				cancel()
				calls = 0
			case "parent":
				q.OpId = "o"
				calls = 0
			case "nested":
				q.OpId = "create:create:o"
				calls = 0
			case "bad scope":
				q.FsGeneration = 0
				calls = 0
			case "unavailable":
				f.err = io.EOF
			case "nil":
				f.out = nil
			case "error code":
				f.out.ErrorCode = "error"
			case "ref statuses":
				f.out.RefStatuses = []*pb.RefPublishStatus{{RefName: "main"}}
			case "unknown":
				f.out.Outcome = unknown
			case "unspecified":
				f.out.Outcome = 0
			}
			got, e := s.RecoverCreation(ctx, creationFixture{f, q}, f)
			if got != want || f.calls != calls || (want == unknown && !errors.Is(e, receive.ErrUnknown)) || (want != unknown && e != nil) {
				t.Fatal(got, e, f.calls)
			}
		})
	}
}

type mergeFixture struct {
	*recoveryFixture
	base, expected string
}

func (f mergeFixture) PendingMerge(ctx context.Context) (*pb.QueryOperationResultRequest, string, string, error) {
	req, err := f.request(), f.denied
	return req, f.base, f.expected, err
}

func TestRecoverMerge(t *testing.T) {
	const sha = "abcdef1234567890abcdef1234567890abcdef12"
	for _, mode := range []string{"success", "no expected", "abort", "rejected", "empty", "unknown", "wrong base", "wrong rejected", "wrong oid", "zero", "zero expected", "uppercase", "short", "nil", "many", "abort with refs", "denied", "invalid branch", "unavailable"} {
		t.Run(mode, func(t *testing.T) {
			s, _, _, _ := setup(t, func(context.Context, *Operation) error { return nil })
			ref := &pb.RefPublishStatus{RefName: "refs/heads/release/main", Ok: true, CommittedOid: sha}
			result := &pb.QueryOperationResultResponse{Outcome: pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED, RefStatuses: []*pb.RefPublishStatus{ref}}
			f := mergeFixture{&recoveryFixture{t: t, out: result}, "release/main", sha}
			calls := 1
			switch mode {
			case "no expected":
				f.expected = ""
			case "abort":
				result.Outcome = pb.OperationOutcome_OPERATION_OUTCOME_ABORTED
				result.RefStatuses = nil
			case "abort with refs":
				result.Outcome = pb.OperationOutcome_OPERATION_OUTCOME_ABORTED
			case "rejected":
				ref.Ok = false
			case "empty":
				result.RefStatuses = nil
			case "unknown":
				result.Outcome = pb.OperationOutcome_OPERATION_OUTCOME_UNKNOWN
			case "wrong base", "wrong rejected":
				ref.RefName = "refs/heads/other"
				ref.Ok = mode == "wrong base"
			case "wrong oid":
				f.expected = sha[1:] + "0"
			case "zero", "zero expected":
				ref.CommittedOid = "0000000000000000000000000000000000000000"
				f.expected = ""
				if mode == "zero expected" {
					f.expected = ref.CommittedOid
				}
			case "uppercase":
				ref.CommittedOid = "A" + sha[1:]
				f.expected = ref.CommittedOid
			case "short":
				ref.CommittedOid = sha[1:]
				f.expected = ref.CommittedOid
			case "nil":
				result.RefStatuses[0] = nil
			case "many":
				result.RefStatuses = append(result.RefStatuses, ref)
			case "denied":
				f.denied = ErrDenied
				calls = 0
			case "invalid branch":
				f.base = "refs/heads/main"
				calls = 0
			case "unavailable":
				f.err = io.EOF
			}
			got, err := s.RecoverMerge(t.Context(), f, f)
			if f.calls != calls {
				t.Fatal(f.calls)
			}
			switch mode {
			case "success":
				if got != sha || err != nil {
					t.Fatal(got, err)
				}
			case "abort":
				if got != "" || err != nil {
					t.Fatal(got, err)
				}
			default:
				if got != "" || !errors.Is(err, receive.ErrUnknown) {
					t.Fatal(got, err)
				}
			}
		})
	}
}
