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

type mergeGrant struct {
	policy
	decision RefDecision
}

func (g mergeGrant) AuthorizeRefs(_ context.Context, _ *pb.SessionStart, _ uint64, id, source string, u []receive.Update) (map[receive.Update]RefDecision, error) {
	if source != "merge" || id != "2" || len(u) != 1 {
		return nil, ErrDenied
	}
	return map[receive.Update]RefDecision{u[0]: g.decision}, nil
}

func TestPublishMerge(t *testing.T) {
	for _, mode := range []string{"ok", "reject", "force", "cas", "missing", "unknown", "wrong", "inconsistent"} {
		t.Run(mode, func(t *testing.T) {
			u := receive.Update{Ref: "refs/heads/main", Old: strings.Repeat("1", 40), New: strings.Repeat("2", 40)}
			d := RequireFastForward
			if mode == "reject" {
				d = RejectRef
			}
			if mode == "force" {
				d = PermitForceOrDelete
			}
			s, w, _, st := setup(t, func(ctx context.Context, op *Operation) error {
				repo, err := op.Repository(ctx, mergeGrant{policy{"demo"}, d}, 1)
				if err != nil {
					return err
				}
				ok, err := op.PublishMerge(ctx, u)
				if op.PublicationStarted() != (d == RequireFastForward) {
					t.Error("unexpected publication dispatch", mode)
				}
				if closeErr := repo.Close(); closeErr != nil {
					return closeErr
				}
				switch mode {
				case "ok", "cas":
					if ok != (mode == "ok") || err != nil {
						t.Error(ok, err)
					}
				case "force", "reject":
					if ok || err != ErrDenied {
						t.Error(ok, err)
					}
				default:
					if ok || err != receive.ErrUnknown {
						t.Error(ok, err)
					}
				}
				return op.RespondREST(200, nil)
			})
			st.HttpRequest = &pb.HttpRequestMeta{Method: "PUT", Path: "/api/v3/repos/space/demo/pulls/1/merge"}
			done := run(s, w)
			w.bindReply(t, 1)
			if d == RequireFastForward {
				q := w.next(t).GetFsRequest()
				pub := q.GetPublishRefs()
				if pub.GetSource() != "merge" || !pub.Atomic || len(pub.Updates) != 1 || pub.Updates[0].AllowNonFf || pub.Updates[0].NewOid != u.New || pub.Updates[0].OldOid != u.Old {
					t.Fatal(pub)
				}
				ref := &pb.RefPublishStatus{RefName: u.Ref, Ok: mode != "cas", CommittedOid: u.New}
				out := &pb.FsResponse{ReqSeq: q.ReqSeq, MutSeq: q.MutSeq, RefStatuses: []*pb.RefPublishStatus{ref}}
				switch mode {
				case "missing":
					out.RefStatuses = nil
				case "wrong":
					ref.CommittedOid = u.Old
				case "unknown":
					out.ErrorCode = "ERR_COMMIT_UNKNOWN"
				case "inconsistent":
					out.Outcome = pb.OperationOutcome_OPERATION_OUTCOME_ABORTED
				}
				w.reply(out)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

type failedPublication struct{ stream }

func (failedPublication) Send(*pb.AGSFrame) error { return io.ErrClosedPipe }

func TestPublicationDispatch(t *testing.T) {
	for _, denied := range []bool{false, true} {
		ctx, cancel := context.WithCancelCause(t.Context())
		m := &mux{ctx: ctx, cancel: cancel, wire: failedPublication{}, check: func(context.Context, bool) error {
			if denied {
				return ErrDenied
			}
			return nil
		}}
		frame := &pb.AGSFrame{Payload: &pb.AGSFrame_FsRequest{FsRequest: &pb.FsRequest{Op: &pb.FsRequest_PublishRefs{PublishRefs: &pb.FsPublishRefsOp{}}}}}
		err := m.send(frame)
		cancel(nil)
		if denied && err != ErrDenied || !denied && err != io.ErrClosedPipe || m.publishStarted.Load() == denied {
			t.Fatal(denied, err, m.publishStarted.Load())
		}
	}
}
