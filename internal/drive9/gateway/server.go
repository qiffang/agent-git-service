package gateway

import (
	"context"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Only an explicit policy denial may return ErrDenied. Backend failures,
// including internal timeouts, must remain distinguishable from denials.
var ErrDenied = errors.New("operation denied")

// Authority owns durable one-time admission, sampling the metadata epoch
// before checking the mapped subject, and operation-specific reauthorization.
type Authority interface {
	Initialize(context.Context, *pb.InitializeWorkspaceRequest) (*pb.InitializeWorkspaceResponse, error)
	Admit(context.Context, *pb.SessionStart) (uint64, error)
	Check(context.Context, *pb.SessionStart, uint64) error
	Bump(context.Context, *pb.CoordinateAuthEpochRequest) (*pb.CoordinateAuthEpochResponse, error)
}

type Handler func(context.Context, *Operation) error
type Server struct {
	pb.UnimplementedAGSGatewayServer
	requireTLS     bool
	replay, epochs replayWindow
	key            []byte
	authority      Authority
	handle         Handler
}

type Operation struct {
	res      response
	start    *pb.SessionStart
	mux      *mux
	admitted uint64
	epoch    atomic.Uint64
}

func New(token string, a Authority, h Handler) (*Server, error) {
	if token == "" || a == nil || h == nil {
		return nil, ErrProtocol
	}
	key, e := hkdf.Key(sha256.New, []byte(token), nil, "drive9:ags-session-signing-v1", 32)
	if e != nil {
		return nil, e
	}
	return &Server{epochs: replayWindow{capacity: 65536}, replay: replayWindow{capacity: 65536}, key: key, authority: a, handle: h}, nil
}

func clean(id string) bool { return id != "" && !strings.ContainsAny(id, "|\x00\r\n") }

func (s *Server) CoordinateAuthEpoch(ctx context.Context, b *pb.CoordinateAuthEpochRequest) (*pb.CoordinateAuthEpochResponse, error) {
	if b == nil || strings.HasPrefix(b.ChangeId, "init:") || strings.HasPrefix(b.ChangeId, "tombstone:") || len(b.TenantId) > 255 || len(b.FsId) > 255 || len(b.ChangeId) > 255 || !clean(b.ChangeId) || !clean(b.TenantId) || !clean(b.FsId) || b.FsGeneration < 1 || !b.BumpMetaEpoch || b.BumpDataEpoch || !s.authenticated(ctx, fmt.Sprintf("epoch|%s|%s|%s|%d", b.ChangeId, b.TenantId, b.FsId, b.FsGeneration)) {
		return nil, status.Error(codes.PermissionDenied, "epoch request rejected")
	}
	out, e := s.authority.Bump(ctx, b)
	if e != nil || out.GetMetaAuthEpoch() == 0 || b.MarkFsDeleted && !out.GetFsDeleted() {
		return nil, status.Error(codes.Unavailable, "epoch change unconfirmed")
	}
	return out, nil
}

func valid(start *pb.SessionStart) bool {
	k := start.GetScope()
	p := start.GetPrincipal()
	if start.GetProtocolVersion() != 1 || k == nil || p == nil || !clean(k.FsId) || !clean(k.TenantId) || k.FsGeneration < 1 || k.DataAuthEpoch == 0 || !parentID(start.OpId) || !clean(p.SubjectId) || !clean(p.SubjectType) || !clean(p.Space) || !validLimits(start.HttpRequest, start.Limits) || !clean(start.HttpRequest.Method) {
		return false
	}
	_, e := hex.DecodeString(start.SessionId)
	return len(start.SessionId) == 64 && e == nil
}

func (s *Server) Handle(w pb.AGSGateway_HandleServer) error {
	ctx0, stop := context.WithTimeout(w.Context(), 15*time.Minute)
	defer stop()
	init := make(chan *pb.ServerFrame, 1)
	go func() {
		f, err := w.Recv()
		if err != nil {
			f = nil
		}
		init <- f
	}()
	var first *pb.ServerFrame
	select {
	case first = <-init:
	case <-ctx0.Done():
		return ctx0.Err()
	}
	if first == nil {
		return status.Error(codes.InvalidArgument, "missing session")
	}
	start := first.GetStart()
	reject := func(code int32) error {
		return sendFrame(ctx0, w, &pb.AGSFrame{Payload: &pb.AGSFrame_Rejected{Rejected: &pb.SessionRejected{HttpStatus: code, ErrorCode: "SESSION_REJECTED"}}})
	}
	if !valid(start) {
		return reject(400)
	}
	k := start.Scope
	binding := fmt.Sprintf("%s|%s|%s|%d", start.SessionId, k.TenantId, k.FsId, k.FsGeneration)
	if !s.authenticated(w.Context(), binding) {
		return reject(403)
	}
	if _, err := ForegroundSubject(start); err != nil {
		return reject(403)
	}
	if !strings.HasPrefix(start.HttpRequest.Path, "/") || !clean(start.HttpRequest.Path) {
		return reject(404)
	}
	deadline := time.UnixMilli(start.Limits.DeadlineUnixMs)
	if !deadline.After(time.Now()) {
		return reject(408)
	}
	if cap := time.Now().Add(15 * time.Minute); deadline.After(cap) {
		deadline = cap
		start.Limits.DeadlineUnixMs = cap.UnixMilli()
	}
	ctx, cancel := context.WithDeadline(ctx0, deadline)
	defer cancel()
	rejectAuthority := func(err error) error {
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		if errors.Is(err, ErrNotFound) {
			return reject(404)
		}
		if errors.Is(err, ErrNotImplemented) {
			return reject(501)
		}
		if errors.Is(err, ErrDenied) {
			return reject(403)
		}
		return reject(503)
	}
	epoch, e := s.authority.Admit(ctx, proto.Clone(start).(*pb.SessionStart))
	if e != nil || epoch == 0 {
		return rejectAuthority(e)
	}
	op := &Operation{start: start, admitted: epoch}
	op.epoch.Store(epoch)
	var mu sync.Mutex
	var checked time.Time
	var checkedEpoch uint64
	check := func(ctx context.Context, fresh bool) error {
		mu.Lock()
		defer mu.Unlock()
		if err := ctx.Err(); err != nil {
			return err
		}
		epoch := op.epoch.Load()
		begin := time.Now()
		if !fresh && epoch == checkedEpoch && begin.Sub(checked) < 900*time.Millisecond {
			return nil
		}
		checked = time.Time{}
		ctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		if err := s.authority.Check(ctx, start, epoch); err != nil {
			return err
		}
		if time.Since(begin) >= time.Second {
			return context.DeadlineExceeded
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		checked, checkedEpoch = begin, epoch
		return nil
	}
	if err := check(ctx, true); err != nil {
		return rejectAuthority(err)
	}
	if e = sendFrame(ctx, w, &pb.AGSFrame{Payload: &pb.AGSFrame_Started{Started: &pb.SessionStarted{ProtocolVersion: 1, MetaAuthEpoch: epoch}}}); e != nil {
		return e
	}
	m, e := newMux(ctx, w, start.HttpRequest, start.Limits, check)
	if e != nil {
		return status.Error(codes.InvalidArgument, "invalid session limits")
	}
	defer m.cancel(context.Canceled)
	op.mux = m
	if err := s.handle(m.ctx, op); err != nil {
		stage, reason := native.Diagnostic(err)
		if stage == "" {
			stage = "handler"
		}
		slog.Error("AGS operation aborted", "stage", stage, "reason", reason)
		return status.Error(codes.Aborted, "operation aborted")
	}
	if m.guard() != nil || !op.res.complete() || !m.drained() {
		return status.Error(codes.Aborted, "operation aborted")
	}
	return m.send(&pb.AGSFrame{Payload: &pb.AGSFrame_Finish{Finish: &pb.SessionFinish{Completed: true}}})
}

func (op *Operation) Start() *pb.SessionStart { return proto.Clone(op.start).(*pb.SessionStart) }

func (op *Operation) Read(b []byte) (int, error) { return op.mux.Read(b) }

// MetaAuthEpoch returns the expected metadata epoch for this stream.
func (op *Operation) MetaAuthEpoch() uint64 { return op.epoch.Load() }

// AdvanceOwnPolicyEpoch is called only after committing the policy, all
// permission gates and this session together. Never adopt another change.
func (op *Operation) AdvanceOwnPolicyEpoch(from, to uint64) bool {
	if from == 0 || from != op.admitted || to == 0 || to != from+1 {
		return false
	}
	h := op.start.HttpRequest
	r, err := ParseREST(h.Method, h.Path)
	if err != nil || !r.ProtectionWrite() {
		return false
	}
	return op.epoch.CompareAndSwap(from, to)
}
