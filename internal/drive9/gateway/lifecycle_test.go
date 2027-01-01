package gateway

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

type ordered struct{ second string }

func (o ordered) ResolveRepository(ctx context.Context, start *pb.SessionStart, epoch uint64, slot pb.RepoSlot) (*pb.BindRepoRequest, error) {
	q, e := policy{"repo"}.ResolveRepository(ctx, start, epoch, slot)
	if slot == 2 {
		q.RepoName = "source"
		q.RepoId = o.second
		q.Mode = pb.AccessMode_ACCESS_MODE_READ_ONLY
	}
	return q, e
}
func TestBindingOrder(t *testing.T) {
	for _, id := range []string{"1", "2", "10", "3", "02", "0", "x", "-3", "+4", " 5"} {
		t.Run(id, func(t *testing.T) {
			s, w, _, _ := setup(t, func(ctx context.Context, op *Operation) error {
				for _, n := range []string{".", "..", "a/b"} {
					if _, _, e := op.bind(ctx, policy{n}, 1); e == nil {
						t.Error(n)
					}
				}
				p := ordered{id}
				r, e := op.Repository(ctx, p, 1)
				if e != nil {
					return e
				}
				defer r.Close()
				src, e := op.Repository(ctx, p, 2)
				if e != nil {
					return e
				}
				defer src.Close()
				if e := op.Respond(200, nil); e != nil {
					return e
				}
				return op.WriteBody(nil, true)
			})
			done := run(s, w)
			w.bindReply(t, 1)
			if id == "3" {
				q := w.next(t).GetBindRepo()
				if q.GetRepoId() != id || q.Slot != 2 || q.ReqSeq != 2 || q.OpId != "o" {
					t.Fatal(q)
				}
				w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_BindRepoResponse{BindRepoResponse: &pb.BindRepoResponse{ReqSeq: 2, Slot: 2, ReadSnapshotGen: 1, RootAttr: &pb.FileAttr{LocalNodeId: "src", Kind: pb.NodeKind_NODE_KIND_DIR}}}}
			}
			if e := <-done; (id == "3") != (e == nil) || w.ctx.Err() != nil {
				t.Fatal(e)
			}
			for len(w.out) > 0 {
				if (<-w.out).GetBindRepo() != nil {
					t.Error("unexpected bind")
				}
			}
		})
	}
}

func TestDrain(t *testing.T) {
	for _, tc := range []string{"unclosed", "dirty", "failed", "denied"} {
		t.Run(tc, func(t *testing.T) {
			s, w, _, _ := setup(t, func(ctx context.Context, op *Operation) error {
				r, _, e := op.bind(ctx, policy{"repo"}, 1)
				if e != nil {
					return e
				}
				if _, e := r.Call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Close{}}); !errors.Is(e, ErrProtocol) {
					t.Error(e)
				}
				switch tc {
				case "dirty":
					_, e = r.Call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Open{Open: &pb.FsOpenOp{Flags: pb.OpenFlags_OPEN_RDWR}}})
				case "failed":
					_, e = r.Call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Fsync{Fsync: &pb.FsFsyncOp{HandleId: 1}}})
				case "denied":
					const ref = "refs/heads/main"
					if got, err := r.publish(ctx, receive.Intent{Atomic: true, Updates: []receive.Update{{Ref: ref, Old: plumbing.ZeroHash.String(), New: plumbing.Hash{1}.String()}}}, "go_commit"); err != nil || got[ref] {
						t.Error(err)
					}
				}
				if e != nil {
					return e
				}
				if tc != "unclosed" {
					r.Close()
				}
				if e := op.Respond(200, nil); e != nil {
					return e
				}
				return op.WriteBody(nil, true)
			})
			done := run(s, w)
			w.bindReply(t, 1)
			if tc != "unclosed" {
				q := w.next(t).GetFsRequest()
				res := &pb.FsResponse{ReqSeq: q.ReqSeq, MutSeq: q.MutSeq, HandleId: 1}
				if tc == "failed" {
					res.Errno = 5
				}
				if tc == "denied" {
					res.RefStatuses = []*pb.RefPublishStatus{{RefName: "refs/heads/main"}}
				}
				w.reply(res)
			}
			if e := <-done; (e == nil) != (tc == "denied") {
				t.Fatal(tc, e)
			}
			for len(w.out) > 0 {
				if (<-w.out).GetFinish() != nil && tc != "denied" {
					t.Error("false completion")
				}
			}
		})
	}
}
func TestBodyCredits(t *testing.T) {
	for _, has := range []bool{true, false} {
		s, w, _, start := setup(t, func(ctx context.Context, op *Operation) error {
			data, e := io.ReadAll(op)
			if e != nil || has && string(data) != "abcde" || !has && len(data) > 0 {
				return ErrProtocol
			}
			headers := map[string]*pb.HeaderValues{"X": {Values: []string{"before"}}}
			if e := op.Respond(200, headers); e != nil {
				return e
			}
			headers["X"].Values[0] = "after"
			return op.WriteBody(nil, true)
		})
		start.HttpRequest.HasBody = has
		start.HttpRequest.ContentLength = -1
		done := run(s, w)
		if has {
			if (<-w.out).GetStarted() == nil || (<-w.out).GetHttpBodyCredit().GetChunks() != 4 {
				t.Fatal("initial")
			}
			for _, c := range "abcd" {
				w.body(string(c), false)
			}
			if (<-w.out).GetHttpBodyCredit().GetChunks() != 1 {
				t.Fatal("credit")
			}
			w.body("e", true)
		}
		if e := <-done; e != nil {
			t.Fatal(e)
		}
		for len(w.out) > 0 {
			f := <-w.out
			if !has && f.GetHttpBodyCredit() != nil {
				t.Error("credit without body")
			}
			if h := f.GetHttpResponseHead(); h != nil && h.Headers["X"].Values[0] != "before" {
				t.Error("headers aliased")
			}
		}
	}
}

type zeroEpoch struct{ *auth }

func (zeroEpoch) Bump(context.Context, *pb.CoordinateAuthEpochRequest) (*pb.CoordinateAuthEpochResponse, error) {
	return &pb.CoordinateAuthEpochResponse{}, nil
}
func TestRejectEpoch(t *testing.T) {
	s, _, a, _ := setup(t, func(context.Context, *Operation) error { return nil })
	ctx := signed(t.Context(), s, "epoch|c|t|ws|1")
	req := &pb.CoordinateAuthEpochRequest{ChangeId: "c", TenantId: "t", FsId: "ws", FsGeneration: 1}
	if _, e := s.CoordinateAuthEpoch(ctx, req); e == nil {
		t.Fatal("no meta bump")
	}
	req.BumpMetaEpoch = true
	req.BumpDataEpoch = true
	if _, e := s.CoordinateAuthEpoch(ctx, req); e == nil {
		t.Fatal("data bump")
	}
	req.BumpDataEpoch = false
	s.authority = zeroEpoch{a}
	if _, e := s.CoordinateAuthEpoch(ctx, req); e == nil {
		t.Fatal("zero epoch")
	}
}

func TestSourceBeforePrimary(t *testing.T) {
	s, w, _, _ := setup(t, func(ctx context.Context, op *Operation) error {
		for _, slot := range []pb.RepoSlot{2, 1} {
			session, e := op.Repository(ctx, ordered{"10"}, slot)
			if e != nil {
				return e
			}
			defer session.Close()
		}
		if e := op.Respond(200, nil); e != nil {
			return e
		}
		return op.WriteBody(nil, true)
	})
	done := run(s, w)
	for j, id := range []string{"10", "2"} {
		q := w.next(t).GetBindRepo()
		if q.GetRepoId() != id || q.Slot != pb.RepoSlot(2-j) || q.ReqSeq != uint64(j+1) {
			t.Fatal(q)
		}
		res := &pb.BindRepoResponse{ReqSeq: q.ReqSeq, Slot: q.Slot, RootAttr: &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_DIR, LocalNodeId: id}}
		if j == 0 {
			res.ReadSnapshotGen = 1
		} else {
			res.WriteGeneration = 1
		}
		w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_BindRepoResponse{BindRepoResponse: res}}
	}
	if e := <-done; e != nil {
		t.Fatal(e)
	}
}
