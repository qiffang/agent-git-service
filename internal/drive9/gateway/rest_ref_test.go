package gateway

import (
	"context"
	"io"
	"strings"
	"testing"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

func TestRESTRefPublication(t *testing.T) {
	for _, tc := range []struct {
		name string
		code int32
	}{
		{"ok", 200}, {"noop", 200}, {"cas", 422}, {"recovered", 200}, {"abort", 422}, {"denied", 422}, {"unknown", 503}, {"rpc", 503}, {"wrong ref", 503}, {"wrong oid", 503}, {"missing", 503}, {"nil", 503}, {"extra", 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := receive.Update{Ref: "refs/heads/topic", Old: strings.Repeat("1", 40), New: strings.Repeat("2", 40)}
			if tc.name == "noop" {
				u.New = u.Old
			}
			status := &pb.RefPublishStatus{RefName: u.Ref, CommittedOid: u.New, Ok: true}
			result := &pb.QueryOperationResultResponse{Outcome: pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED, RefStatuses: []*pb.RefPublishStatus{status}}
			f := &recoveryFixture{t: t, out: result}
			switch tc.name {
			case "abort":
				result.Outcome = pb.OperationOutcome_OPERATION_OUTCOME_ABORTED
				result.RefStatuses = nil
			case "denied", "cas":
				status.Ok = false
			case "unknown":
				result.Outcome = pb.OperationOutcome_OPERATION_OUTCOME_UNKNOWN
			case "rpc":
				f.err = io.EOF
			case "wrong ref":
				status.RefName = "refs/heads/other"
			case "wrong oid":
				status.CommittedOid = u.Old
			case "missing":
				result.RefStatuses = nil
			case "nil":
				result.RefStatuses[0] = nil
			case "extra":
				result.RefStatuses = append(result.RefStatuses, status)
			}
			var server *Server
			s, w, _, st := setup(t, func(ctx context.Context, op *Operation) error {
				repo, err := op.Repository(ctx, policy{"demo"}, 1)
				if err != nil {
					return err
				}
				ok, err := op.PublishRESTRef(ctx, u, server, f)
				repo.Close()
				if err != nil {
					return op.RespondREST(503, nil)
				}
				if !ok {
					return op.RespondREST(422, nil)
				}
				return op.RespondREST(200, nil)
			})
			server = s
			st.Scope.FsGeneration = 2
			w.ctx = signed(w.ctx, s, st.SessionId+"|t|ws|2")
			st.HttpRequest = &pb.HttpRequestMeta{Method: "PATCH", Path: "/api/v3/repos/space/demo/git/refs/heads/topic"}
			st.Limits.MaxFrameBytes = 4096
			done := run(s, w)
			w.bindReply(t, 1)
			calls := 0
			if tc.name != "noop" {
				q := w.next(t).GetFsRequest()
				p := q.GetPublishRefs()
				if p == nil || p.Source != "go_commit" || !p.Atomic || len(p.Updates) != 1 || p.Updates[0].RefName != u.Ref {
					t.Fatal(q)
				}
				reply := &pb.FsResponse{ReqSeq: q.ReqSeq, MutSeq: q.MutSeq, RefStatuses: result.RefStatuses}
				if tc.name != "ok" && tc.name != "cas" {
					reply.RefStatuses = nil
					reply.ErrorCode = "ERR_COMMIT_UNKNOWN"
					calls = 1
				}
				w.reply(reply)
			}
			if got := w.next(t).GetHttpResponseHead().GetStatusCode(); got != tc.code {
				t.Fatal(got)
			}
			if !w.next(t).GetHttpResponseChunk().GetEof() {
				t.Fatal("missing EOF")
			}
			if err := <-done; err != nil || f.calls != calls {
				t.Fatal(err, f.calls)
			}
		})
	}
}
