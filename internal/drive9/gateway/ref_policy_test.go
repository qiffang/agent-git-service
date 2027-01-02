package gateway

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

func TestSelectRefs(t *testing.T) {
	zero := strings.Repeat("0", 40)
	a := receive.Update{Ref: "refs/heads/main", Old: strings.Repeat("1", 40), New: strings.Repeat("2", 40)}
	b := receive.Update{Ref: "refs/locks/x", Old: a.New, New: zero}
	for _, tc := range []string{"mixed", "atomic", "missing", "extra", "wrong tuple", "unknown", "duplicate", "force create", "tag", "force", "delete denied", "all denied"} {
		t.Run(tc, func(t *testing.T) {
			x := a
			if tc == "tag" {
				x.Ref = "refs/tags/v1"
			}
			if tc == "force create" {
				x.Old = zero
			}
			i := receive.Intent{Atomic: tc == "atomic", Updates: []receive.Update{x, b}, PushOptions: true, Options: []string{"a\xff"}}
			d := map[receive.Update]RefDecision{x: RejectRef, b: PermitForceOrDelete}
			switch tc {
			case "missing":
				delete(d, b)
			case "extra":
				d[receive.Update{}] = RejectRef
			case "wrong tuple":
				delete(d, b)
				bad := b
				bad.Old = x.Old
				d[bad] = PermitForceOrDelete
			case "unknown":
				d[x] = 99
			case "duplicate":
				i.Updates[1] = x
			case "force", "force create":
				d[x] = PermitForceOrDelete
			case "tag":
				d[x] = RequireFastForward
			case "delete denied":
				d[x] = RequireFastForward
				d[b] = RequireFastForward
			case "all denied":
				d[b] = RejectRef
			}
			op, err := selectRefs(i, "proc_receive", d)
			switch tc {
			case "atomic", "all denied":
				if err != nil || len(op.Updates) != 0 {
					t.Fatal(op, err)
				}
			case "mixed", "tag":
				if err != nil || len(op.Updates) != 1 || op.Updates[0].RefName != b.Ref || !op.Updates[0].AllowNonFf || !op.HasPushOptions || string(op.PushOptions[0]) != "a\xff" {
					t.Fatal(op, err)
				}
			case "delete denied":
				if err != nil || len(op.Updates) != 1 || op.Updates[0].RefName != x.Ref || op.Updates[0].AllowNonFf {
					t.Fatal(op, err)
				}
			case "force":
				if err != nil || len(op.Updates) != 2 || !op.Updates[0].AllowNonFf || op.Updates[0].RefName != x.Ref {
					t.Fatal(op, err)
				}
			default:
				if err != ErrProtocol || op != nil {
					t.Fatal(op, err)
				}
			}
		})
	}
}

type mixedPolicy struct {
	policy
	t   *testing.T
	all bool
}

func (p mixedPolicy) AuthorizeRefs(ctx context.Context, start *pb.SessionStart, epoch uint64, id, source string, u []receive.Update) (map[receive.Update]RefDecision, error) {
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) > 2*time.Second || start.Scope.FsId != "ws" || epoch != 9 || id != "2" || source != "proc_receive" || len(u) != 2 {
		p.t.Error("wrong policy binding")
		return nil, ErrDenied
	}
	d := PermitForceOrDelete
	if p.all {
		d = RejectRef
	}
	return map[receive.Update]RefDecision{u[0]: RejectRef, u[1]: d}, nil
}

func TestPublishSubset(t *testing.T) {
	a := receive.Update{Ref: "refs/heads/main", Old: strings.Repeat("1", 40), New: strings.Repeat("2", 40)}
	b := receive.Update{Ref: "refs/heads/topic", Old: a.New, New: strings.Repeat("0", 40)}
	for _, tc := range []string{"ok", "wrong receipt", "atomic", "all", "unknown", "extra", "errno", "missing policy"} {
		t.Run(tc, func(t *testing.T) {
			s, w, _, start := setup(t, func(ctx context.Context, op *Operation) error {
				var p RepositoryPolicy = mixedPolicy{policy{"repo"}, t, tc != "atomic" && tc != "ok" && tc != "wrong receipt"}
				if tc == "missing policy" {
					p = struct{ RepositoryPolicy }{policy{"repo"}}
				}
				r, _, err := op.bindResolved(ctx, p, 1)
				if err != nil {
					return err
				}
				defer r.Close()
				if _, err := r.Call(ctx, &pb.FsRequest{Op: &pb.FsRequest_PublishRefs{PublishRefs: &pb.FsPublishRefsOp{}}}); err != ErrProtocol {
					t.Error("raw publish", err)
				}
				result, err := r.publish(ctx, receive.Intent{Atomic: tc == "atomic", PushOptions: true, Options: []string{"option"}, Updates: []receive.Update{a, b}}, "proc_receive")
				switch tc {
				case "wrong receipt", "unknown", "extra", "errno":
					if !errors.Is(err, receive.ErrUnknown) || result != nil {
						t.Error(result, err)
					}
				case "atomic", "all":
					if err != nil || len(result) != 2 || result[a.Ref] || result[b.Ref] {
						t.Error(result, err)
					}
				case "missing policy":
					if err != ErrProtocol || result != nil {
						t.Error(result, err)
					}
				default:
					if err != nil || len(result) != 2 || result[a.Ref] || !result[b.Ref] {
						t.Error(result, err)
					}
				}
				if err != nil {
					return err
				}
				if err = op.Respond(200, nil); err != nil {
					return err
				}
				return op.WriteBody(nil, true)
			})
			start.HttpRequest.Path = "/space/repo.git/git-receive-pack"
			start.PushIntent = &pb.FrozenPushIntent{Atomic: tc == "atomic", HasPushOptions: true, PushOptions: [][]byte{[]byte("option")}, Refs: []*pb.ExpectedRefIntent{{RefName: a.Ref, OldOid: a.Old, NewOid: a.New}, {RefName: b.Ref, OldOid: b.Old, NewOid: b.New}}}
			done := run(s, w)
			w.bindReply(t, 1)
			if tc == "ok" || tc == "wrong receipt" {
				q := w.next(t).GetFsRequest()
				updates := q.GetPublishRefs().GetUpdates()
				if len(updates) != 1 || updates[0].RefName != b.Ref || !updates[0].AllowNonFf {
					t.Fatal(q)
				}
				ref := b.Ref
				if tc == "wrong receipt" {
					ref = a.Ref
				}
				w.reply(&pb.FsResponse{ReqSeq: q.ReqSeq, MutSeq: q.MutSeq, RefStatuses: []*pb.RefPublishStatus{{RefName: ref, Ok: true, CommittedOid: b.New}}})
			}
			if tc != "missing policy" && tc != "ok" && tc != "wrong receipt" {
				q := w.next(t).GetFsRequest()
				op := q.GetPublishRefs()
				if op == nil || q.MutSeq != 1 || op.Source != "proc_receive" || len(op.Updates) != 0 || op.Atomic != (tc == "atomic") || !op.HasPushOptions || len(op.PushOptions) != 1 || string(op.PushOptions[0]) != "option" {
					t.Fatal(q)
				}
				resp := &pb.FsResponse{ReqSeq: q.ReqSeq, MutSeq: q.MutSeq}
				switch tc {
				case "unknown":
					resp.Outcome = pb.OperationOutcome_OPERATION_OUTCOME_UNKNOWN
				case "extra":
					resp.RefStatuses = []*pb.RefPublishStatus{{RefName: a.Ref}}
				case "errno":
					resp.Errno = 5
				}
				w.reply(resp)
			}
			if err := <-done; (err == nil) != (tc == "ok" || tc == "all" || tc == "atomic") {
				t.Fatal(err)
			}
			for len(w.out) > 0 {
				if (<-w.out).GetFsRequest() != nil {
					t.Fatal("unexpected publication")
				}
			}
		})
	}
}

func TestPublicationSource(t *testing.T) {
	u := receive.Update{Ref: "refs/heads/main", Old: strings.Repeat("1", 40), New: strings.Repeat("2", 40)}
	for _, tc := range []string{"push", "commit", "unknown", "empty", "missing frozen", "frozen commit", "atomic", "option flag", "option count", "option data", "commit options", "commit non atomic", "commit multiple"} {
		t.Run(tc, func(t *testing.T) {
			source := "proc_receive"
			i := receive.Intent{Atomic: true, Updates: []receive.Update{u}, PushOptions: true, Options: []string{"a\xff"}}
			f := &pb.FrozenPushIntent{Atomic: true, HasPushOptions: true, PushOptions: [][]byte{[]byte("a\xff")}, Refs: []*pb.ExpectedRefIntent{{RefName: u.Ref, OldOid: u.Old, NewOid: u.New}}}
			if strings.HasPrefix(tc, "commit") || tc == "frozen commit" {
				source = "go_commit"
				if tc != "commit options" {
					i.PushOptions = false
					i.Options = nil
				}
				if tc != "frozen commit" {
					f = nil
				}
			}
			switch tc {
			case "unknown":
				source = "fake"
			case "empty":
				source = ""
			case "missing frozen":
				f = nil
			case "atomic":
				i.Atomic = false
			case "option flag":
				i.PushOptions = false
			case "option count":
				i.Options = nil
			case "option data":
				i.Options[0] = "b"
			case "commit non atomic":
				i.Atomic = false
			case "commit multiple":
				i.Updates = append(i.Updates, u)
			}
			if validPublicationSource(&pb.SessionStart{PushIntent: f}, source, i) != (tc == "push" || tc == "commit") {
				t.Fatal(tc)
			}
		})
	}
}

func TestDirectPushNamespaces(t *testing.T) {
	const zero = "0000000000000000000000000000000000000000"
	old, next := strings.Repeat("1", 40), strings.Repeat("2", 40)
	for _, tc := range []struct {
		ref, newOID string
		keep, force bool
	}{
		{"refs/pull", next, false, false},
		{"refs/heads", zero, false, false},
		{"refs/tags", next, false, false},
		{"refs/foo", next, false, false},
		{"refs/locks", zero, false, false},
		{"refs/pull/7/head", next, false, false},
		{"refs/pull/7/head", zero, false, false},
		{"refs/locks/task", next, true, false},
		{"refs/locks/task", zero, true, true},
		{"refs/custom/item", next, true, false},
		{"refs/custom/item", zero, true, true},
		{"refs/heads/pull/x", next, true, true},
		{"refs/tags/v1", next, true, true},
	} {
		u := receive.Update{Ref: tc.ref, Old: old, New: tc.newOID}
		op, err := selectRefs(receive.Intent{Updates: []receive.Update{u}}, "proc_receive", map[receive.Update]RefDecision{u: PermitForceOrDelete})
		if err != nil || len(op.Updates) != 0 && !tc.keep || tc.keep && (len(op.Updates) != 1 || op.Updates[0].AllowNonFf != tc.force || op.Updates[0].OldOid != old) {
			t.Fatalf("%+v: %v %v", tc, op, err)
		}
	}
	a := receive.Update{Ref: "refs/pull/1/head", Old: zero, New: next}
	b := receive.Update{Ref: "refs/heads/topic", Old: zero, New: next}
	for _, atomic := range []bool{false, true} {
		op, err := selectRefs(receive.Intent{Updates: []receive.Update{a, b}, Atomic: atomic}, "proc_receive", map[receive.Update]RefDecision{a: RequireFastForward, b: RequireFastForward})
		if err != nil || atomic && len(op.Updates) != 0 || !atomic && (len(op.Updates) != 1 || op.Updates[0].RefName != b.Ref) {
			t.Fatal(atomic, op, err)
		}
	}
}

func TestMergeSource(t *testing.T) {
	for _, tc := range []string{"ok", "post", "ref", "frozen", "delete", "force", "multi", "options", "wrong branch", "same"} {
		st := &pb.SessionStart{HttpRequest: &pb.HttpRequestMeta{Method: "PUT", Path: "/api/v3/repos/space/demo/pulls/1/merge"}}
		u := receive.Update{Ref: "refs/heads/main", Old: strings.Repeat("1", 40), New: strings.Repeat("2", 40)}
		i := receive.Intent{Atomic: true, Updates: []receive.Update{u}}
		switch tc {
		case "post":
			st.HttpRequest.Method = "POST"
		case "ref":
			st.HttpRequest.Path = "/api/v3/repos/space/demo/branches/main/protection"
		case "frozen":
			st.PushIntent = &pb.FrozenPushIntent{}
		case "delete":
			i.Updates[0].New = strings.Repeat("0", 40)
		case "force":
			i.Atomic = false
		case "multi":
			i.Updates = append(i.Updates, u)
		case "options":
			i.PushOptions = true
		case "wrong branch":
			i.Updates[0].Ref = "refs/tags/x"
		case "same":
			i.Updates[0].New = u.Old
		}
		if validPublicationSource(st, "merge", i) != (tc == "ok") {
			t.Fatal(tc)
		}
	}
}
