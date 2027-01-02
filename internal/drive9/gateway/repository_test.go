package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

type policy struct{ name string }

func (p policy) ResolveRepository(_ context.Context, _ *pb.SessionStart, _ uint64, slot pb.RepoSlot) (*pb.BindRepoRequest, error) {
	return &pb.BindRepoRequest{Slot: slot, Space: "space", RepoId: "2", RepoName: p.name, Mode: pb.AccessMode_ACCESS_MODE_READ_WRITE}, nil
}

func (w *wire) next(t *testing.T) *pb.AGSFrame {
	t.Helper()
	for {
		select {
		case f := <-w.out:
			if f.GetStarted() == nil && f.GetHttpBodyCredit() == nil {
				return f
			}
		case <-w.ctx.Done():
			t.Fatal("missing frame")
		}
	}
}

func (w *wire) bindReply(t *testing.T, slot pb.RepoSlot) {
	t.Helper()
	b := w.next(t).GetBindRepo()
	if b.GetReqSeq() != 1 || b.GetSlot() != 1 || b.GetRepoId() != "2" {
		t.Fatal(b)
	}
	w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_BindRepoResponse{BindRepoResponse: &pb.BindRepoResponse{ReqSeq: 1, Slot: slot, WriteGeneration: 3, RootAttr: &pb.FileAttr{LocalNodeId: "root", Kind: pb.NodeKind_NODE_KIND_DIR}}}}
}

func (w *wire) reply(r *pb.FsResponse) {
	w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_FsResponse{FsResponse: r}}
}

func run(s *Server, w *wire) <-chan error {
	done := make(chan error, 1)
	go func() { done <- s.Handle(w) }()
	return done
}

func TestSequencing(t *testing.T) {
	for _, tc := range []string{"ok", "slot", "seq", "mut", "short", "bad append"} {
		t.Run(tc, func(t *testing.T) {
			s, w, _, start := setup(t, func(ctx context.Context, op *Operation) error {
				if _, _, e := op.bind(ctx, policy{"other"}, 1); e == nil {
					return errors.New("scope accepted")
				}
				if _, _, e := op.bind(ctx, policy{"repo"}, 2); e == nil {
					return errors.New("secondary write")
				}
				r, _, e := op.bind(ctx, policy{"repo"}, 1)
				if e != nil {
					return e
				}
				defer r.Close()
				if _, _, e := op.bind(ctx, policy{"repo"}, 1); e == nil {
					return errors.New("rebind")
				}
				requests := []*pb.FsRequest{
					{Op: &pb.FsRequest_Open{Open: &pb.FsOpenOp{Flags: pb.OpenFlags_OPEN_WRONLY}}},
					{Op: &pb.FsRequest_WriteAt{WriteAt: &pb.FsWriteAtOp{HandleId: 1, Data: []byte("x"), Append: tc == "bad append"}}},
					{Op: &pb.FsRequest_Fsync{Fsync: &pb.FsFsyncOp{HandleId: 1}}},
					{Op: &pb.FsRequest_Close{Close: &pb.FsCloseOp{HandleId: 1}}},
				}
				for j, req := range requests {
					if _, e := r.Call(ctx, req); e != nil {
						return e
					}
					if j == 0 {
						if _, e := r.Call(ctx, &pb.FsRequest{Op: &pb.FsRequest_PublishRefs{PublishRefs: &pb.FsPublishRefsOp{}}}); e == nil {
							t.Error("publish with dirty handle")
						}
					}
				}
				if tc == "short" || tc == "bad append" {
					if r.failed == nil {
						t.Error("lost write error")
					}
					return ErrProtocol
				}
				b, e := io.ReadAll(op)
				if e != nil || string(b) != "abcd" {
					return ErrProtocol
				}
				if e := op.Respond(200, nil); e != nil {
					return e
				}
				return op.WriteBody(nil, true)
			})
			start.Principal.ScopedRepoName = "repo"
			for j, c := range "abcd" {
				w.body(string(c), j == 3)
			}
			done := run(s, w)
			if tc == "slot" {
				w.bindReply(t, 2)
			} else {
				w.bindReply(t, 1)
				for j, mut := range []uint64{1, 2, 0, 3} {
					q := w.next(t).GetFsRequest()
					if q.GetReqSeq() != uint64(j+2) || q.Slot != 1 || q.MutSeq != mut {
						t.Fatal(q)
					}
					r := &pb.FsResponse{ReqSeq: q.ReqSeq, MutSeq: mut, HandleId: 1, BytesWritten: 1}
					switch tc {
					case "seq":
						r.ReqSeq++
					case "mut":
						r.MutSeq++
					case "bad append":
						r.PinnedOffset = -1
					case "short":
						r.BytesWritten = 0
					}
					w.reply(r)
					if tc == "seq" || tc == "mut" {
						break
					}
				}
			}
			if err := <-done; (err == nil) != (tc == "ok") {
				t.Fatal(tc, err)
			}
		})
	}
}

func TestPush(t *testing.T) {
	packet := func(s string) string { return fmt.Sprintf("%04x%s", len(s)+4, s) }
	old, next, ref := strings.Repeat("0", 40), strings.Repeat("1", 40), "refs/heads/main"
	command := old + " " + next + " " + ref
	prefix := packet("shallow "+next) + packet(command+"\x00report-status-v2 atomic push-options") + "0000" + packet("a\xff") + "0000"
	for _, tc := range []string{"ok", "ref", "report", "shallow", "option", "unknown", "conflict", "exit", "other target", "wrong service"} {
		t.Run(tc, func(t *testing.T) {
			s, w, _, start := setup(t, func(ctx context.Context, op *Operation) error {
				push, e := op.push(ctx, policy{"repo"}, nil)
				if e != nil {
					return e
				}
				defer push.Close()
				if _, _, err := op.NativeFiles(ctx, 1001, 1002, 8192); err != nil {
					return err
				}
				if _, _, err := op.NativeFiles(ctx, 1001, 1002, 8192); err != ErrProtocol {
					return ErrProtocol
				}
				body, e := io.ReadAll(push.Body)
				if e != nil || string(body) != prefix+"PACK" {
					return ErrProtocol
				}
				hook := packet("version=1\x00atomic push-options") + "0000" + packet(command) + "0000" + packet("a\xff") + "0000"
				var out bytes.Buffer
				e = push.trusted.Serve(ctx, strings.NewReader(hook), &out)
				if tc == "unknown" && !errors.Is(e, receive.ErrUnknown) {
					t.Errorf("unexpected %v", e)
				}
				if e != nil {
					return e
				}
				if !strings.Contains(out.String(), "ok "+ref) {
					return ErrProtocol
				}
				line := "ok " + ref + "\n"
				if tc == "conflict" {
					line = "ng " + ref + " denied\n"
				}
				var exit error
				if tc == "exit" {
					exit = io.ErrUnexpectedEOF
				}
				return push.FinishCGI(strings.NewReader("Content-Type: application/x-git-receive-pack-result\r\n\r\n"+packet("unpack ok\n")+packet(line)+"0000"), exit)
			})
			start.HttpRequest.ContentLength = -1
			start.HttpRequest.Path = "/space/repo.git/git-receive-pack"
			start.Limits.MaxFrameBytes = 4096
			start.Limits.MaxPushBytes = 512
			f := &pb.FrozenPushIntent{Atomic: true, ReportStatusV2: true, HasPushOptions: true, PushOptions: [][]byte{[]byte("a\xff")}, ShallowOids: []string{next}, Refs: []*pb.ExpectedRefIntent{{RefName: ref, OldOid: old, NewOid: next}}}
			start.PushIntent = f
			switch tc {
			case "other target":
				start.HttpRequest.Path = "/space/other.git/git-receive-pack"
			case "wrong service":
				start.HttpRequest.Path = "/space/repo.git/git-upload-pack"
			case "ref":
				f.Refs[0].RefName += "2"
			case "report":
				f.ReportStatusV2 = false
			case "shallow":
				f.ShallowOids = nil
			case "option":
				f.PushOptions = nil
			}
			w.body(prefix+"PACK", true)
			done := run(s, w)
			if tc == "ok" || tc == "unknown" || tc == "conflict" || tc == "exit" {
				w.bindReply(t, 1)
				q := w.next(t).GetFsRequest()
				if q.GetPublishRefs().GetSource() != "proc_receive" || q.MutSeq != 1 || !q.GetPublishRefs().Atomic {
					t.Fatal(q)
				}
				st := &pb.RefPublishStatus{RefName: ref, Ok: true, CommittedOid: next}
				if tc == "unknown" {
					st.CommittedOid = old
				}
				w.reply(&pb.FsResponse{ReqSeq: q.ReqSeq, MutSeq: q.MutSeq, RefStatuses: []*pb.RefPublishStatus{st}})
			}
			if e := <-done; (e == nil) != (tc == "ok") {
				t.Fatal(tc, e)
			}
			if tc == "ok" {
				if w.next(t).GetHttpResponseHead().GetStatusCode() != 200 {
					t.Fatal("missing response")
				}
				chunk := w.next(t).GetHttpResponseChunk()
				if !chunk.GetEof() || !bytes.Contains(chunk.GetData(), []byte("ok "+ref)) {
					t.Fatal(chunk)
				}
			}
			for len(w.out) > 0 {
				frame := <-w.out
				if frame.GetHttpResponseHead() != nil || frame.GetHttpResponseChunk() != nil {
					t.Fatal("unverified response")
				}
				if frame.GetBindRepo() != nil {
					t.Error("bound mismatched push")
				}
			}
		})
	}
}

func TestWriteOnlyCannotMount(t *testing.T) {
	s, w, _, start := setup(t, func(ctx context.Context, op *Operation) error {
		_, _, err := op.bind(ctx, policy{"repo"}, 1)
		if err == nil {
			t.Error("write-only bare repository")
		}
		return err
	})
	start.Principal.AllowedActions = []string{"write"}
	if e := s.Handle(w); e == nil {
		t.Fatal("accepted")
	}
	for len(w.out) > 0 {
		if (<-w.out).GetBindRepo() != nil {
			t.Fatal("bound")
		}
	}
}
func TestSealed(t *testing.T) {
	s, w, _, _ := setup(t, func(ctx context.Context, op *Operation) error {
		r, _, err := op.bind(ctx, policy{"repo"}, 1)
		if err != nil {
			return err
		}
		defer r.Close()
		i := receive.Intent{Atomic: true, Updates: []receive.Update{{Ref: "refs/heads/main", New: "1"}}}
		if _, err := r.publish(ctx, i, "go_commit"); err != nil {
			return err
		}
		if _, err := r.Call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Mkdir{Mkdir: &pb.FsMkdirOp{RelPath: "objects/new"}}}); !errors.Is(err, ErrProtocol) {
			t.Error("mutation after publication", err)
		}
		if _, err := r.publish(ctx, i, "go_commit"); !errors.Is(err, receive.ErrUnknown) {
			t.Error("repeat publication", err)
		}
		if err := op.Respond(200, nil); err != nil {
			return err
		}
		return op.WriteBody(nil, true)
	})
	done := run(s, w)
	w.bindReply(t, 1)
	q := w.next(t).GetFsRequest()
	w.reply(&pb.FsResponse{ReqSeq: q.ReqSeq, MutSeq: q.MutSeq, RefStatuses: []*pb.RefPublishStatus{{RefName: "refs/heads/main", Ok: true, CommittedOid: "1"}}})
	if e := <-done; e == nil {
		t.Fatal(e)
	}
}

type blockedWire struct {
	*wire
	entered chan struct{}
}

func (w *blockedWire) Send(f *pb.AGSFrame) error {
	if f.GetFsRequest() != nil {
		close(w.entered)
		<-w.ctx.Done()
		return w.ctx.Err()
	}
	return w.wire.Send(f)
}

func TestCloseDuringBlockedSend(t *testing.T) {
	for _, tc := range []string{"close", "caller"} {
		t.Run(tc, func(t *testing.T) {
			ready := make(chan *repository, 1)
			call, cancel := context.WithCancel(t.Context())
			defer cancel()
			s, w, _, _ := setup(t, func(ctx context.Context, op *Operation) error {
				r, _, e := op.bind(ctx, policy{"repo"}, 1)
				if e != nil {
					return e
				}
				ready <- r
				_, err := r.Call(call, &pb.FsRequest{Op: &pb.FsRequest_Stat{Stat: &pb.FsStatOp{}}})
				if !errors.Is(err, context.Canceled) {
					t.Error(err)
				}
				return err
			})
			b := &blockedWire{wire: w, entered: make(chan struct{})}
			done := make(chan error, 1)
			go func() { done <- s.Handle(b) }()
			w.bindReply(t, 1)
			select {
			case <-b.entered:
			case <-w.ctx.Done():
				t.Fatal("send not entered")
			}
			r := <-ready
			if tc == "close" {
				r.Close()
			} else {
				cancel()
			}
			select {
			case e := <-done:
				if e == nil || w.ctx.Err() != nil {
					t.Fatal(e, w.ctx.Err())
				}
			case <-w.ctx.Done():
				t.Fatal("session deadline reached")
			}
		})
	}
}

func TestRepoSessionCloseWhileHeadBlocked(t *testing.T) {
	ready := make(chan func() error, 1)
	s, w, _, _ := setup(t, func(ctx context.Context, op *Operation) error {
		session, e := op.Repository(ctx, policy{"repo"}, 1)
		if e != nil {
			return e
		}
		ready <- session.Close
		if _, e := session.HeadSHA(ctx, "main"); e == nil {
			t.Error("read succeeded")
		}
		if _, e := session.HeadSHA(ctx, "main"); e == nil {
			t.Error("closed session reused")
		}
		return ErrProtocol
	})
	b := &blockedWire{wire: w, entered: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- s.Handle(b) }()
	w.bindReply(t, 1)
	select {
	case <-b.entered:
	case <-w.ctx.Done():
		t.Fatal("send not entered")
	}
	closeRepo := <-ready
	closed := make(chan error, 1)
	go func() { closed <- closeRepo() }()
	select {
	case e := <-closed:
		if e != nil {
			t.Fatal(e)
		}
	case <-w.ctx.Done():
		t.Fatal("close blocked")
	}
	if e := <-done; e == nil || w.ctx.Err() != nil || len(w.out) != 0 {
		t.Fatal(e, w.ctx.Err())
	}
}

func TestBindID(t *testing.T) {
	for _, tc := range []struct {
		parent, id, want string
		create           bool
	}{
		{"o", "", "o", false}, {"o", "o", "o", false}, {"o", "create:o", "", false},
		{"o", "", "create:o", true}, {"o", "create:o", "create:o", true}, {"o", "o", "", true}, {"o", "create:x", "", true},
		{"create:o", "", "", true}, {strings.Repeat("x", 120), "", "create:" + strings.Repeat("x", 120), true},
		{strings.Repeat("x", 121), "", "", true}, {strings.Repeat("x", 121), "", "", false},
	} {
		q := &pb.BindRepoRequest{Slot: 1, Mode: pb.AccessMode_ACCESS_MODE_READ_WRITE, OpId: tc.id, CreateIfMissing: tc.create}
		if e := bindID(tc.parent, q); (e == nil) != (tc.want != "") || e == nil && q.OpId != tc.want {
			t.Fatal(tc, e)
		}
	}
	for _, q := range []*pb.BindRepoRequest{{Slot: 2, Mode: pb.AccessMode_ACCESS_MODE_READ_WRITE, CreateIfMissing: true}, {Slot: 1, Mode: pb.AccessMode_ACCESS_MODE_READ_ONLY, CreateIfMissing: true}} {
		if bindID("o", q) == nil {
			t.Fatal(q)
		}
	}
	if !nextRepoID("10", "2") || nextRepoID("2", "10") || nextRepoID("10", "10") {
		t.Fatal("byte order")
	}
}

type rejectResolution struct{ t *testing.T }

func (p rejectResolution) ResolveRepository(context.Context, *pb.SessionStart, uint64, pb.RepoSlot) (*pb.BindRepoRequest, error) {
	p.t.Error("resolved unverified push")
	return nil, ErrProtocol
}

func TestOrdinaryRepositoryRejectsReceivePack(t *testing.T) {
	for _, tc := range []string{"without intent", "with intent", "other route with intent"} {
		t.Run(tc, func(t *testing.T) {
			s, w, _, st := setup(t, func(ctx context.Context, op *Operation) error {
				repo, err := op.Repository(ctx, rejectResolution{t}, pb.RepoSlot_REPO_SLOT_PRIMARY)
				if repo != nil || !errors.Is(err, ErrProtocol) {
					t.Error(repo, err)
				}
				return err
			})
			if tc != "without intent" {
				st.PushIntent = &pb.FrozenPushIntent{Refs: []*pb.ExpectedRefIntent{{RefName: "refs/heads/main"}}}
			}
			if tc != "other route with intent" {
				st.HttpRequest.Path = "/space/repo.git/git-receive-pack"
			}
			if e := s.Handle(w); e == nil {
				t.Fatal("accepted push")
			}
			started := false
			for len(w.out) > 0 {
				f := <-w.out
				started = started || f.GetStarted() != nil
				if f.GetBindRepo() != nil {
					t.Fatal("sent bind")
				}
			}
			if !started {
				t.Fatal("did not reach handler")
			}
		})
	}
}

func TestRangeFrameLimit(t *testing.T) {
	r := &repository{m: &mux{frame: 3}}
	if _, err := r.Call(t.Context(), &pb.FsRequest{Op: &pb.FsRequest_ReadAt{ReadAt: &pb.FsReadAtOp{Length: 4}}}); err != ErrProtocol || r.failed != nil {
		t.Fatal(err, r.failed)
	}
	if _, err := r.Call(t.Context(), &pb.FsRequest{Op: &pb.FsRequest_WriteAt{WriteAt: &pb.FsWriteAtOp{Data: []byte("long")}}}); err != ErrProtocol || r.failed != ErrProtocol {
		t.Fatal(err, r.failed)
	}
	if _, err := r.Call(t.Context(), &pb.FsRequest{Op: &pb.FsRequest_PublishRefs{PublishRefs: &pb.FsPublishRefsOp{}}}); err != ErrProtocol {
		t.Fatal(err)
	}
}

func TestNativeFilesBinding(t *testing.T) {
	for _, tc := range []struct {
		name        string
		frame       int
		uid         uint32
		write, deny bool
	}{
		{"read", 4096, 1001, false, false},
		{"write", 256 << 10, 1001, true, false},
		{"small frame", 4095, 1001, true, true},
		{"root", 4096, 0, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			m := &mux{ctx: ctx, frame: tc.frame, check: func(context.Context, bool) error { return nil }}
			op := &Operation{mux: m}
			m.bound[pb.RepoSlot_REPO_SLOT_SECONDARY_SRC] = &repository{m: m}
			if _, _, e := op.NativeFiles(ctx, 1001, 1002, 8192); e != ErrProtocol {
				t.Fatal("source-only attachment", e)
			}
			m.bound[pb.RepoSlot_REPO_SLOT_PRIMARY] = &repository{m: m, writable: tc.write}
			ep, l, e := op.NativeFiles(ctx, tc.uid, 1002, 8192)
			if tc.deny {
				if e == nil || ep != nil || l.Ticket != ([32]byte{}) {
					t.Fatal("invalid launch accepted")
				}
			} else if e != nil || ep == nil || l.Ticket == ([32]byte{}) || l.Frame != uint32(tc.frame) || (l.Writable == 1) != tc.write || l.UID != tc.uid || l.GID != 1002 || l.IDBytes != 8192 {
				t.Fatal("incorrect launch binding", e)
			}
			if _, _, e := op.NativeFiles(ctx, 1001, 1002, 8192); e != ErrProtocol {
				t.Fatal("repeat attachment", e)
			}
		})
	}
}

func (policy) AuthorizeRefs(_ context.Context, _ *pb.SessionStart, _ uint64, _, _ string, updates []receive.Update) (map[receive.Update]RefDecision, error) {
	d := map[receive.Update]RefDecision{}
	for _, u := range updates {
		d[u] = RequireFastForward
		if u.New == strings.Repeat("0", 40) {
			d[u] = PermitForceOrDelete
		}
	}
	return d, nil
}

func TestReceivePackKeep(t *testing.T) {
	name := "pack-" + strings.Repeat("a", 40) + ".keep"
	dst := "objects/pack/" + name
	for _, tc := range []string{"ok", "exists", "unrelated", "remove error", "moved"} {
		t.Run(tc, func(t *testing.T) {
			s, w, _, _ := setup(t, func(ctx context.Context, op *Operation) error {
				r, _, err := op.bind(ctx, policy{"repo"}, 1)
				if err != nil {
					return err
				}
				defer r.Close()
				r.attached.Store(true)
				src := "objects/tmp_objdir-incoming-ABC123/pack/" + name
				target := dst
				if tc == "unrelated" {
					target += ".other"
				}
				if _, err = r.Call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Link{Link: &pb.FsLinkOp{OldRelPath: src, NewRelPath: target}}}); err != nil {
					return err
				}
				if tc == "moved" {
					if _, err = r.Call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Rename{Rename: &pb.FsRenameOp{OldRelPath: dst, NewRelPath: "tmp"}}}); err != nil {
						return err
					}
				}
				_, err = r.call(ctx, &pb.FsRequest{Op: &pb.FsRequest_PublishRefs{PublishRefs: &pb.FsPublishRefsOp{Source: "proc_receive"}}})
				if tc == "remove error" {
					if err != ErrProtocol || r.failed == nil || r.sealed {
						t.Error("failed cleanup", err)
					}
					return ErrProtocol
				}
				if err != nil {
					return err
				}
				for _, rm := range []*pb.FsRemoveOp{{RelPath: dst}, {RelPath: dst}, {RelPath: dst, Directory: true}, {RelPath: dst + ".other"}} {
					res, e := r.Call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Remove{Remove: rm}})
					if tc == "ok" && rm.RelPath == dst && !rm.Directory {
						if e != nil || res.GetErrno() != 2 {
							t.Error(res, e)
						}
					} else if e != ErrProtocol {
						t.Error("unexpected unsealed remove", rm, e)
					}
				}
				if _, err = io.ReadAll(op); err != nil {
					return err
				}
				if err = op.Respond(200, nil); err != nil {
					return err
				}
				return op.WriteBody(nil, true)
			})
			w.body("abcd", true)
			done := run(s, w)
			w.bindReply(t, 1)
			for mut := uint64(1); ; mut++ {
				q := w.next(t).GetFsRequest()
				if q.GetMutSeq() != mut || q.ReqSeq != mut+1 {
					t.Fatal(q)
				}
				res := &pb.FsResponse{ReqSeq: q.ReqSeq, MutSeq: mut}
				switch {
				case mut == 1:
					if q.GetLink() == nil {
						t.Fatal(q)
					}
					if tc == "exists" {
						res.Errno = 17
					}
				case mut == 2 && tc == "moved":
					if q.GetRename() == nil {
						t.Fatal(q)
					}
				case mut == 2 && (tc == "ok" || tc == "remove error"):
					if q.GetRemove().GetRelPath() != dst || q.GetRemove().Directory {
						t.Fatal(q)
					}
					if tc == "remove error" {
						res.Errno = 5
					}
				default:
					if q.GetPublishRefs() == nil {
						t.Fatal(q)
					}
				}
				w.reply(res)
				if q.GetPublishRefs() != nil || res.Errno == 5 {
					break
				}
			}
			if e := <-done; (e != nil) != (tc == "remove error") {
				t.Fatal(e)
			}
		})
	}
}

func TestPackKeepOwnership(t *testing.T) {
	dst := "objects/pack/pack-" + strings.Repeat("0", 40) + ".keep"
	var k packKeeps
	ok := &pb.FsResponse{}
	missing := &pb.FsResponse{Errno: 2, ErrorCode: "ERR_NOT_FOUND"}
	rm := &pb.FsRequest{Op: &pb.FsRequest_Remove{Remove: &pb.FsRemoveOp{RelPath: dst}}}
	k.record(rm, missing)
	if k.cleaned[dst] {
		t.Fatal("unowned remove")
	}
	open := &pb.FsRequest{Op: &pb.FsRequest_Open{Open: &pb.FsOpenOp{RelPath: dst, Create: true}}}
	mv := &pb.FsRequest{Op: &pb.FsRequest_Rename{Rename: &pb.FsRenameOp{NewRelPath: dst}}}
	for _, req := range []*pb.FsRequest{open, mv, &pb.FsRequest{Op: &pb.FsRequest_CreateExcl{CreateExcl: &pb.FsCreateExclOp{RelPath: dst}}}} {
		if o := req.GetOpen(); o != nil {
			o.Exclusive = true
		}
		if m := req.GetRename(); m != nil {
			m.NoReplace = true
		}
		k.record(req, &pb.FsResponse{Errno: 17})
		if k.active[dst] {
			t.Fatal("claimed existing file")
		}
		k.record(req, ok)
		if !k.active[dst] || k.cleaned[dst] {
			t.Fatal("missing registration")
		}
		k.record(&pb.FsRequest{Op: &pb.FsRequest_Rename{Rename: &pb.FsRenameOp{OldRelPath: dst, NewRelPath: dst}}}, ok)
		k.record(rm, &pb.FsResponse{ErrorCode: "ERR_IO"})
		if !k.active[dst] || k.cleaned[dst] {
			t.Fatal("failed remove")
		}
		k.record(rm, missing)
		if k.active[dst] || !k.cleaned[dst] {
			t.Fatal("missing cleanup")
		}
	}
	for _, p := range []string{strings.ToUpper(dst), dst + ".tmp", "/" + dst, dst[1:], strings.Replace(dst, "0", "A", 1)} {
		open.GetOpen().RelPath = p
		open.GetOpen().Exclusive = false
		if k.needsProbe(open) {
			t.Fatal(p)
		}
	}
}

func TestPreexistingKeep(t *testing.T) {
	dst := "objects/pack/pack-" + strings.Repeat("b", 40) + ".keep"
	for _, rename := range []bool{false, true} {
		t.Run(fmt.Sprint(rename), func(t *testing.T) {
			s, w, _, _ := setup(t, func(ctx context.Context, op *Operation) error {
				r, _, err := op.bind(ctx, policy{"repo"}, 1)
				if err != nil {
					return err
				}
				defer r.Close()
				r.attached.Store(true)
				req := &pb.FsRequest{Op: &pb.FsRequest_Open{Open: &pb.FsOpenOp{Create: true, RelPath: dst, Flags: pb.OpenFlags_OPEN_WRONLY}}}
				if rename {
					req = &pb.FsRequest{Op: &pb.FsRequest_Rename{Rename: &pb.FsRenameOp{OldRelPath: "tmp", NewRelPath: dst}}}
				}
				res, err := r.Call(ctx, req)
				if err != nil || res.Errno != 0 {
					return ErrProtocol
				}
				if !rename {
					if _, err = r.Call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Close{Close: &pb.FsCloseOp{HandleId: res.HandleId}}}); err != nil {
						return err
					}
				}
				if _, err = r.call(ctx, &pb.FsRequest{Op: &pb.FsRequest_PublishRefs{PublishRefs: &pb.FsPublishRefsOp{Source: "proc_receive"}}}); err != nil {
					return err
				}
				if _, err = r.Call(ctx, &pb.FsRequest{Op: &pb.FsRequest_Remove{Remove: &pb.FsRemoveOp{RelPath: dst}}}); err != ErrProtocol {
					t.Error("absorbed foreign marker")
				}
				if _, err = io.ReadAll(op); err != nil {
					return err
				}
				if err = op.Respond(200, nil); err != nil {
					return err
				}
				return op.WriteBody(nil, true)
			})
			w.body("abcd", true)
			done := run(s, w)
			w.bindReply(t, 1)
			for i := uint64(1); ; i++ {
				q := w.next(t).GetFsRequest()
				if q.GetMutSeq() != i {
					t.Fatal(q)
				}
				res := &pb.FsResponse{ReqSeq: q.ReqSeq, MutSeq: i}
				switch {
				case i <= 2:
					if rename {
						if q.GetRename().GetNewRelPath() != dst || q.GetRename().NoReplace != (i == 1) {
							t.Fatal(q)
						}
					} else {
						if q.GetOpen().GetRelPath() != dst || q.GetOpen().Create != (i == 1) || q.GetOpen().Exclusive != (i == 1) {
							t.Fatal(q)
						}
						if i == 2 {
							res.HandleId = 5
						}
					}
					if i == 1 {
						res.Errno = 17
						res.ErrorCode = "ERR_ALREADY_EXISTS"
					}
				case !rename && i == 3:
					if q.GetClose().GetHandleId() != 5 {
						t.Fatal(q)
					}
				default:
					if q.GetPublishRefs() == nil {
						t.Fatal(q)
					}
				}
				w.reply(res)
				if q.GetPublishRefs() != nil {
					break
				}
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}
