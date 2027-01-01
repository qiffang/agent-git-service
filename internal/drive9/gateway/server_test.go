package gateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type auth struct {
	admitted atomic.Int32
	checked  atomic.Int32
	revoked  atomic.Bool
}

func (a *auth) Admit(context.Context, *pb.SessionStart) (uint64, error) {
	a.admitted.Add(1)
	return 9, nil
}

func (a *auth) Check(ctx context.Context, s *pb.SessionStart, v uint64) error {
	a.checked.Add(1)
	if a.revoked.Load() || v != 9 || s.Scope.FsId != "ws" {
		return ErrProtocol
	}
	return ctx.Err()
}

func (a *auth) Bump(context.Context, *pb.CoordinateAuthEpochRequest) (*pb.CoordinateAuthEpochResponse, error) {
	return &pb.CoordinateAuthEpochResponse{MetaAuthEpoch: 10}, nil
}

type wire struct {
	grpc.ServerStream
	ctx context.Context
	in  chan *pb.ServerFrame
	out chan *pb.AGSFrame
}

func (w *wire) Context() context.Context { return w.ctx }

func (w *wire) Recv() (*pb.ServerFrame, error) {
	select {
	case f := <-w.in:
		return f, nil
	case <-w.ctx.Done():
		return nil, w.ctx.Err()
	}
}

func (w *wire) Send(f *pb.AGSFrame) error {
	select {
	case w.out <- f:
		return nil
	case <-w.ctx.Done():
		return w.ctx.Err()
	}
}

func (w *wire) body(data string, end bool) {
	w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_HttpBody{HttpBody: &pb.HttpBodyChunk{Data: []byte(data), Eof: end}}}
}

func signed(ctx context.Context, s *Server, binding string) context.Context {
	md, err := s.credentials(binding).GetRequestMetadata(ctx)
	if err != nil {
		panic(err)
	}
	return metadata.NewIncomingContext(ctx, metadata.New(md))
}

func setup(t *testing.T, h Handler) (*Server, *wire, *auth, *pb.SessionStart) {
	t.Helper()
	a := new(auth)
	s, e := New("test", a, h)
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	id := strings.Repeat("a", 64)
	w := &wire{ctx: signed(ctx, s, id+"|t|ws|1"), in: make(chan *pb.ServerFrame, 16), out: make(chan *pb.AGSFrame, 16)}
	start := &pb.SessionStart{ProtocolVersion: 1, SessionId: id, OpId: "o", Scope: &pb.WorkspaceScope{TenantId: "t", FsId: "ws", FsGeneration: 1, DataAuthEpoch: 2}, Principal: &pb.VerifiedPrincipal{SubjectType: "credential_lineage", SubjectId: "tidbcloud_iam:user", Space: "space", AllowedActions: []string{"read", "write"}}, Limits: &pb.SessionLimits{DeadlineUnixMs: time.Now().Add(time.Minute).UnixMilli(), MaxFrameBytes: 4, MaxInflightOps: 8, MaxPushBytes: 32}, HttpRequest: &pb.HttpRequestMeta{Method: "POST", Path: "/x", HasBody: true, ContentLength: 4}}
	w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_Start{Start: start}}
	return s, w, a, start
}

func TestRejectBeforeAdmission(t *testing.T) {
	for _, tc := range []string{"method", "path", "bad version", "bad limit", "wrong generation", "expired", "no tls", "duplicate", "bad signature", "bad id"} {
		t.Run(tc, func(t *testing.T) {
			s, w, a, start := setup(t, func(context.Context, *Operation) error { panic("handler entered") })
			switch tc {
			case "method":
				start.HttpRequest.Method = ""
			case "path":
				start.HttpRequest.Path = ""
			case "bad version":
				start.ProtocolVersion++
			case "bad limit":
				start.Limits.MaxInflightOps = 9
			case "wrong generation":
				start.Scope.FsGeneration++
			case "expired":
				start.Limits.DeadlineUnixMs = 0
			case "no tls":
				s.requireTLS = true
			case "duplicate", "bad signature":
				md, _ := metadata.FromIncomingContext(w.ctx)
				if tc == "duplicate" {
					md.Append(bindingHeader, md.Get(bindingHeader)[0])
				} else {
					md.Set("x-drive9-ags-signature", "invalid")
				}
				w.ctx = metadata.NewIncomingContext(w.ctx, md)
			case "bad id":
				start.Scope.TenantId = "a|b"
			}
			if err := s.Handle(w); err != nil || a.admitted.Load() != 0 || len(w.out) != 1 || (<-w.out).GetRejected() == nil {
				t.Fatal(tc, err)
			}
		})
	}
}

func TestEpochBinding(t *testing.T) {
	s, w, _, _ := setup(t, func(context.Context, *Operation) error { return nil })
	req := &pb.CoordinateAuthEpochRequest{ChangeId: "c", TenantId: "t", FsId: "ws", FsGeneration: 1, BumpMetaEpoch: true}
	if _, e := s.CoordinateAuthEpoch(w.ctx, req); e == nil {
		t.Fatal("session binding accepted")
	}
	ctx := signed(t.Context(), s, "epoch|c|t|ws|1")
	if out, e := s.CoordinateAuthEpoch(ctx, req); e != nil || out.MetaAuthEpoch != 10 {
		t.Fatal(out, e)
	}
	ctx = signed(t.Context(), s, "epoch|c|t|ws|1")
	req.MarkFsDeleted = true
	if _, e := s.CoordinateAuthEpoch(ctx, req); e == nil {
		t.Fatal("unconfirmed deletion")
	}
}

func TestResponse(t *testing.T) {
	s, w, auth, _ := setup(t, func(ctx context.Context, op *Operation) error {
		op.Start().Scope.FsId = "other"
		if op.Start().Scope.FsId != "ws" || op.WriteBody(nil, true) == nil || op.Respond(200, map[string]*pb.HeaderValues{"X": {Values: []string{"a\rb"}}}) == nil {
			return ErrProtocol
		}
		b, e := io.ReadAll(op)
		if e != nil || string(b) != "abcd" {
			return ErrProtocol
		}
		if op.Respond(200, nil) != nil || op.Respond(200, nil) == nil || op.WriteBody([]byte("12345"), true) != nil || op.WriteBody(nil, true) == nil {
			return ErrProtocol
		}
		return nil
	})
	w.body("abcd", true)
	if e := s.Handle(w); e != nil {
		t.Fatal(e)
	}
	if auth.checked.Load() != 2 {
		t.Fatal("expected one admission and one response check", auth.checked.Load())
	}
	if len(w.out) != 6 || (<-w.out).GetStarted().GetMetaAuthEpoch() != 9 || (<-w.out).GetHttpBodyCredit().GetChunks() != 4 || (<-w.out).GetHttpResponseHead().GetStatusCode() != 200 {
		t.Fatal("response framing")
	}
	b, c := (<-w.out).GetHttpResponseChunk(), (<-w.out).GetHttpResponseChunk()
	if string(b.Data) != "1234" || b.Eof || string(c.Data) != "5" || !c.Eof || !(<-w.out).GetFinish().GetCompleted() {
		t.Fatal(b, c)
	}
}

func TestExpiredAuthorization(t *testing.T) {
	var a *auth
	s, w, authority, _ := setup(t, func(ctx context.Context, op *Operation) error {
		a.revoked.Store(true)
		time.Sleep(910 * time.Millisecond)
		return op.mux.guard()
	})
	a = authority
	if err := s.Handle(w); err == nil || a.checked.Load() != 2 {
		t.Fatal(err, a.checked.Load())
	}
}

func TestAbort(t *testing.T) {
	for _, tc := range []string{"over credit", "too long", "too short", "cancel", "revoked", "unfinished", "wrong seq", "error after eof"} {
		t.Run(tc, func(t *testing.T) {
			var a *auth
			s, w, authority, _ := setup(t, func(ctx context.Context, op *Operation) error {
				switch tc {
				case "over credit", "cancel", "wrong seq":
					<-ctx.Done()
					if !errors.Is(context.Cause(ctx), ErrProtocol) && !errors.Is(context.Cause(ctx), context.Canceled) {
						t.Error(context.Cause(ctx))
					}
				case "revoked":
					a.revoked.Store(true)
					if op.Respond(200, nil) == nil {
						t.Error("revoked")
					}
				case "unfinished":
					return op.Respond(200, nil)
				case "error after eof":
					op.Respond(200, nil)
					op.WriteBody(nil, true)
					return io.ErrUnexpectedEOF
				default:
					if _, err := io.ReadAll(op); !errors.Is(err, ErrProtocol) {
						t.Error(err)
					}
				}
				return nil
			})
			a = authority
			switch tc {
			case "over credit":
				for range 5 {
					w.body("a", false)
				}
			case "too long":
				w.body("12345", true)
			case "too short":
				w.body("a", true)
			case "cancel":
				w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_Cancel{Cancel: &pb.RevokeOrCancel{}}}
			case "wrong seq":
				w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_FsResponse{FsResponse: &pb.FsResponse{ReqSeq: 1}}}
			}
			if e := s.Handle(w); e == nil {
				t.Fatal("accepted")
			}
			for len(w.out) > 0 {
				if (<-w.out).GetFinish() != nil {
					t.Fatal("finished")
				}
			}
		})
	}
}

type failCredit struct{ *wire }

func (f failCredit) Send(frame *pb.AGSFrame) error {
	if frame.GetHttpBodyCredit() != nil {
		return io.ErrClosedPipe
	}
	return f.wire.Send(frame)
}
func TestFailedCredit(t *testing.T) {
	s, w, _, _ := setup(t, func(context.Context, *Operation) error { panic("handler entered") })
	if s.Handle(failCredit{w}) == nil {
		t.Fatal("missing error")
	}
}

type failingAuth struct {
	*auth
	admit, check error
	cancel       context.CancelFunc
}

func (f failingAuth) Admit(ctx context.Context, s *pb.SessionStart) (uint64, error) {
	if f.cancel != nil {
		f.cancel()
	}
	return 1, f.admit
}
func (f failingAuth) Check(context.Context, *pb.SessionStart, uint64) error { return f.check }
func TestAuthorityFailures(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want int32
	}{
		{"denied", errors.Join(ErrDenied, ErrProtocol), 403}, {"outage", io.EOF, 503}, {"dependency deadline", context.DeadlineExceeded, 503}, {"dependency canceled", context.Canceled, 503},
	} {
		for _, admit := range []bool{true, false} {
			t.Run(tc.name, func(t *testing.T) {
				s, w, a, _ := setup(t, func(context.Context, *Operation) error { panic("entered") })
				f := failingAuth{auth: a}
				if admit {
					f.admit = tc.err
				} else {
					f.check = tc.err
				}
				s.authority = f
				if e := s.Handle(w); e != nil || len(w.out) != 1 || (<-w.out).GetRejected().GetHttpStatus() != tc.want {
					t.Fatal(admit, e)
				}
			})
		}
	}
	s, w, a, _ := setup(t, func(context.Context, *Operation) error { panic("entered") })
	ctx, cancel := context.WithCancel(w.ctx)
	defer cancel()
	w.ctx = ctx
	s.authority = failingAuth{auth: a, cancel: cancel, admit: context.Canceled}
	if e := s.Handle(w); e == nil || len(w.out) != 0 {
		t.Fatal(e)
	}
}

func TestSessionExpiryCap(t *testing.T) {
	s, w, a, start := setup(t, func(context.Context, *Operation) error { panic("entered") })
	s.authority = failingAuth{auth: a, admit: ErrDenied}
	start.Limits.DeadlineUnixMs = time.Now().Add(time.Hour).UnixMilli()
	before := time.Now().Add(15 * time.Minute).UnixMilli()
	if e := s.Handle(w); e != nil || len(w.out) != 1 || (<-w.out).GetRejected().GetHttpStatus() != 403 {
		t.Fatal(e)
	}
	if expiry := start.Limits.DeadlineUnixMs; expiry < before || expiry > time.Now().Add(15*time.Minute).UnixMilli() {
		t.Fatal(expiry)
	}
}

func (a *auth) Initialize(_ context.Context, r *pb.InitializeWorkspaceRequest) (*pb.InitializeWorkspaceResponse, error) {
	return &pb.InitializeWorkspaceResponse{MetaAuthEpoch: 1, InitGeneration: r.InitGeneration, FsDeleted: r.TombstoneOnly}, nil
}

func TestInitializeBinding(t *testing.T) {
	s, _, _, _ := setup(t, func(context.Context, *Operation) error { panic("handler") })
	r := &pb.InitializeWorkspaceRequest{TenantId: "t", FsId: "ws", FsGeneration: 1, InitGeneration: 2, ChangeId: "init:1:2"}
	for _, bad := range []string{"", "init:1:1", "init:01:2", "tombstone:x"} {
		r.ChangeId = bad
		if ValidInitialization(r) {
			t.Fatal(bad)
		}
	}
	r.ChangeId = "init:1:2"
	ctx := signed(t.Context(), s, "init|init:1:2|t|ws|1|2|0")
	if _, e := s.InitializeWorkspace(ctx, r); e != nil {
		t.Fatal(e)
	}
	if _, e := s.InitializeWorkspace(ctx, r); e == nil {
		t.Fatal("replay")
	}
	r.ChangeId = "tombstone:op"
	r.TombstoneOnly = true
	for _, wrong := range []string{"init|tombstone:op|t|ws|1|2|0", "init|tombstone:op|t|ws|1|3|1", "epoch|tombstone:op|t|ws|1"} {
		if _, e := s.InitializeWorkspace(signed(t.Context(), s, wrong), r); e == nil {
			t.Fatal(wrong)
		}
	}
	if out, e := s.InitializeWorkspace(signed(t.Context(), s, "init|tombstone:op|t|ws|1|2|1"), r); e != nil || !out.GetFsDeleted() {
		t.Fatal(out, e)
	}
}

type initResult struct {
	*auth
	result *pb.InitializeWorkspaceResponse
	err    error
}

func (a initResult) Initialize(context.Context, *pb.InitializeWorkspaceRequest) (*pb.InitializeWorkspaceResponse, error) {
	return a.result, a.err
}

func TestUnconfirmedInitialization(t *testing.T) {
	s, _, a, _ := setup(t, func(context.Context, *Operation) error { panic("handler") })
	r := &pb.InitializeWorkspaceRequest{TenantId: "t", FsId: "ws", FsGeneration: 1, InitGeneration: 1, ChangeId: "tombstone:delete", TombstoneOnly: true}
	for _, reply := range []initResult{
		{a, nil, nil},
		{a, &pb.InitializeWorkspaceResponse{InitGeneration: 1, FsDeleted: true}, nil},
		{a, &pb.InitializeWorkspaceResponse{InitGeneration: 0, MetaAuthEpoch: 1, FsDeleted: true}, nil},
		{a, &pb.InitializeWorkspaceResponse{InitGeneration: 1, MetaAuthEpoch: 1}, nil},
		{a, &pb.InitializeWorkspaceResponse{InitGeneration: 1, MetaAuthEpoch: 1, FsDeleted: true}, io.EOF},
	} {
		s.authority = reply
		if out, e := s.InitializeWorkspace(signed(t.Context(), s, "init|tombstone:delete|t|ws|1|1|1"), r); out != nil || status.Code(e) != codes.Unavailable {
			t.Fatal(out, e)
		}
	}
}

func TestInitializationFields(t *testing.T) {
	s, _, a, _ := setup(t, func(context.Context, *Operation) error { panic("handler") })
	for _, id := range []string{"init:1:1", "tombstone:del"} {
		b := &pb.CoordinateAuthEpochRequest{ChangeId: id, FsGeneration: 1, TenantId: "t", FsId: "ws", BumpMetaEpoch: true}
		if _, e := s.CoordinateAuthEpoch(signed(t.Context(), s, "epoch|"+id+"|t|ws|1"), b); status.Code(e) != codes.PermissionDenied {
			t.Fatal(id, e)
		}
	}
	for _, field := range []string{"id", "fs", "tenant", "operation", "generation", "init"} {
		r := &pb.InitializeWorkspaceRequest{TenantId: "t", FsId: "ws", FsGeneration: 1, InitGeneration: 1, TombstoneOnly: true, ChangeId: "tombstone:op"}
		long := strings.Repeat("a", 256)
		switch field {
		case "id":
			r.ChangeId = "tombstone:" + long
		case "fs":
			r.FsId = long
		case "tenant":
			r.TenantId = long
		case "operation":
			r.ChangeId = "tombstone:"
		case "generation":
			r.FsGeneration = 0
		case "init":
			r.InitGeneration = -1
		}
		if ValidInitialization(r) {
			t.Fatal(field)
		}
	}
	s.authority = initResult{a, &pb.InitializeWorkspaceResponse{InitGeneration: 2, MetaAuthEpoch: 3, FsDeleted: true}, nil}
	r := &pb.InitializeWorkspaceRequest{TenantId: "t", FsId: "ws", FsGeneration: 1, InitGeneration: 1, TombstoneOnly: true, ChangeId: "tombstone:op"}
	if out, e := s.InitializeWorkspace(signed(t.Context(), s, "init|tombstone:op|t|ws|1|1|1"), r); e != nil || out.GetInitGeneration() != 2 {
		t.Fatal(out, e)
	}
}

type policyEpochAuth struct {
	*auth
	current atomic.Uint64
}

func (a *policyEpochAuth) Check(ctx context.Context, _ *pb.SessionStart, v uint64) error {
	if a.current.Load() != v {
		return ErrDenied
	}
	return ctx.Err()
}

func TestOwnPolicyEpoch(t *testing.T) {
	for _, tc := range []struct {
		method  string
		revoked bool
	}{{"PUT", false}, {"DELETE", false}, {"DELETE", true}} {
		a := new(policyEpochAuth)
		a.current.Store(9)
		s, w, base, st := setup(t, func(_ context.Context, op *Operation) error {
			if op.MetaAuthEpoch() != 9 || op.AdvanceOwnPolicyEpoch(8, 9) || op.AdvanceOwnPolicyEpoch(9, 11) {
				t.Fatal("invalid advance")
			}
			a.current.Store(10)
			if !op.AdvanceOwnPolicyEpoch(9, 10) || op.AdvanceOwnPolicyEpoch(9, 10) || op.AdvanceOwnPolicyEpoch(10, 11) || op.MetaAuthEpoch() != 10 {
				t.Fatal("expected exactly one advance")
			}
			if tc.revoked {
				a.current.Store(11)
			}
			return op.RespondREST(204, nil)
		})
		a.auth = base
		s.authority = a
		st.HttpRequest = &pb.HttpRequestMeta{Method: tc.method, Path: "/api/v3/repos/space/demo/branches/main/protection"}
		st.Limits.MaxFrameBytes = 4096
		err := s.Handle(w)
		if len(w.out) == 0 || (<-w.out).GetStarted().GetMetaAuthEpoch() != 9 {
			t.Fatal("incorrect admission")
		}
		if tc.revoked {
			if status.Code(err) != codes.Aborted || len(w.out) != 0 {
				t.Fatalf("revocation: %v, frames %d", err, len(w.out))
			}
		} else if err != nil || w.next(t).GetHttpResponseHead().GetStatusCode() != 204 || !w.next(t).GetHttpResponseChunk().GetEof() || !w.next(t).GetFinish().GetCompleted() {
			t.Fatalf("own commit: %v", err)
		}
	}
}

func TestRejectUnrelatedEpochAdvance(t *testing.T) {
	op := &Operation{start: &pb.SessionStart{HttpRequest: &pb.HttpRequestMeta{Method: "GET", Path: "/api/v3/repos/space/demo/branches/main/protection"}}, admitted: 9}
	op.epoch.Store(9)
	if op.AdvanceOwnPolicyEpoch(9, 10) {
		t.Fatal("read advanced epoch")
	}
	op.start.HttpRequest.Method = "PUT"
	op.admitted = ^uint64(0)
	op.epoch.Store(op.admitted)
	if op.AdvanceOwnPolicyEpoch(op.admitted, 0) {
		t.Fatal("epoch wrapped")
	}
}

func TestHandlerLogRedaction(t *testing.T) {
	var out bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&out, nil)))
	defer slog.SetDefault(prev)
	s, w, _, _ := setup(t, func(context.Context, *Operation) error {
		return errors.Join(errors.New("private-token"), syscall.EROFS)
	})
	err := s.Handle(w)
	if status.Code(err) != codes.Aborted || status.Convert(err).Message() != "operation aborted" {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "private-token") || !strings.Contains(out.String(), "stage=handler") || !strings.Contains(out.String(), "errno=30") {
		t.Fatal("bad diagnostic")
	}
}
