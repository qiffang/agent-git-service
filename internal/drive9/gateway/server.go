package gateway

import (
	"context"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Only an explicit policy denial may return ErrDenied. Backend failures,
// including internal timeouts, must remain distinguishable from denials.
var ErrDenied = errors.New("operation denied")

// Authority owns durable one-time admission, sampling the metadata epoch
// before checking the mapped subject, and operation-specific reauthorization.
type Authority interface {
	Admit(context.Context, *pb.SessionStart) (uint64, error)
	Check(context.Context, *pb.SessionStart, uint64) error
	Bump(context.Context, *pb.CoordinateAuthEpochRequest) (*pb.CoordinateAuthEpochResponse, error)
}

type Handler func(context.Context, *Operation) error
type Server struct {
	pb.UnimplementedAGSGatewayServer
	token     string
	key       []byte
	authority Authority
	handle    Handler
}

type Operation struct {
	res   response
	start *pb.SessionStart
	mux   *mux
	epoch uint64
}

func New(token string, a Authority, h Handler) (*Server, error) {
	if token == "" || a == nil || h == nil {
		return nil, ErrProtocol
	}
	key, e := hkdf.Key(sha256.New, []byte(token), nil, "drive9:ags-session-signing-v1", 32)
	if e != nil {
		return nil, e
	}
	return &Server{token: token, key: key, authority: a, handle: h}, nil
}

func clean(id string) bool { return id != "" && !strings.ContainsAny(id, "|\x00\r\n") }

func (s *Server) authenticated(ctx context.Context, binding string) bool {
	p, ok := peer.FromContext(ctx)
	if !ok || p == nil {
		return false
	}
	tls, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tls.State.VerifiedChains) == 0 {
		return false
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return false
	}
	exact := func(k, v string) bool {
		values := md.Get(k)
		return len(values) == 1 && hmac.Equal([]byte(values[0]), []byte(v))
	}
	mac := hmac.New(sha256.New, s.key)
	mac.Write([]byte(binding))
	return exact("authorization", "Bearer "+s.token) && exact("x-drive9-ags-binding", binding) && exact("x-drive9-ags-signature", hex.EncodeToString(mac.Sum(nil)))
}

func (s *Server) CoordinateAuthEpoch(ctx context.Context, b *pb.CoordinateAuthEpochRequest) (*pb.CoordinateAuthEpochResponse, error) {
	if b == nil || !clean(b.ChangeId) || !clean(b.TenantId) || !clean(b.FsId) || b.FsGeneration < 1 || !b.BumpMetaEpoch || b.BumpDataEpoch || !s.authenticated(ctx, fmt.Sprintf("epoch|%s|%s|%s|%d", b.ChangeId, b.TenantId, b.FsId, b.FsGeneration)) {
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
	if start.GetProtocolVersion() != 1 || k == nil || p == nil || !clean(k.FsId) || !clean(k.TenantId) || k.FsGeneration < 1 || k.DataAuthEpoch == 0 || !clean(start.OpId) || !clean(p.SubjectId) || !clean(p.SubjectType) || !clean(p.Space) || !validLimits(start.HttpRequest, start.Limits) || !clean(start.HttpRequest.Method) || !strings.HasPrefix(start.HttpRequest.Path, "/") || !clean(start.HttpRequest.Path) {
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
	deadline := time.UnixMilli(start.Limits.DeadlineUnixMs)
	if !deadline.After(time.Now()) {
		return reject(408)
	}
	if cap := time.Now().Add(15 * time.Minute); deadline.After(cap) {
		deadline = cap
	}
	ctx, cancel := context.WithDeadline(ctx0, deadline)
	defer cancel()
	rejectAuthority := func(err error) error {
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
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
	check := func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		begin := time.Now()
		if err := s.authority.Check(ctx, start, epoch); err != nil {
			return err
		}
		if time.Since(begin) >= time.Second {
			return context.DeadlineExceeded
		}
		return ctx.Err()
	}
	if err := check(ctx); err != nil {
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
	op := &Operation{start: start, mux: m, epoch: epoch}
	if err := s.handle(m.ctx, op); err != nil || m.guard() != nil || !op.res.complete() || !m.drained() {
		return status.Error(codes.Aborted, "operation aborted")
	}
	return m.send(&pb.AGSFrame{Payload: &pb.AGSFrame_Finish{Finish: &pb.SessionFinish{Completed: true}}})
}

func (op *Operation) Start() *pb.SessionStart { return proto.Clone(op.start).(*pb.SessionStart) }

func (op *Operation) Read(b []byte) (int, error) { return op.mux.Read(b) }
