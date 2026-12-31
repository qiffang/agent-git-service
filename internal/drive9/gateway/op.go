package gateway

import (
	"context"
	"os"
	"slices"
	"strings"
	"sync"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"github.com/ngaut/agent-git-service/internal/gitstore"
	"golang.org/x/net/http/httpguts"
	"google.golang.org/protobuf/proto"
)

// RepositoryPolicy resolves immutable identifiers from the metadata authority.
// Client-selected identifiers must not be passed to BindRepo directly.
type RepositoryPolicy interface {
	ResolveRepository(context.Context, *pb.SessionStart, uint64, pb.RepoSlot) (*pb.BindRepoRequest, error)
}

const createPrefix = "create:"

func parentID(id string) bool {
	return clean(id) && len(id) <= 120 && !strings.HasPrefix(id, createPrefix)
}

// CreationID is the only bind sub-operation. Reserve and recover with
// exactly this key, separately from any reference publication.
func CreationID(parent string) (string, error) {
	if !parentID(parent) {
		return "", ErrProtocol
	}
	return createPrefix + parent, nil
}

func bindID(parent string, req *pb.BindRepoRequest) error {
	if !parentID(parent) {
		return ErrProtocol
	}
	expected := parent
	if req.CreateIfMissing {
		if req.Slot != pb.RepoSlot_REPO_SLOT_PRIMARY || req.Mode != pb.AccessMode_ACCESS_MODE_READ_WRITE {
			return ErrProtocol
		}
		var e error
		expected, e = CreationID(parent)
		if e != nil {
			return e
		}
	}
	if req.OpId != "" && req.OpId != expected {
		return os.ErrPermission
	}
	req.OpId = expected
	return nil
}

func (op *Operation) bind(ctx context.Context, policy RepositoryPolicy, slot pb.RepoSlot) (*repository, string, error) {
	// A push must go through Push, which consumes and verifies the body
	// before it asks the policy to resolve the target.
	h := op.start.GetHttpRequest()
	if op.start.GetPushIntent() != nil || h.GetMethod() == "POST" && strings.HasSuffix(h.GetPath(), "/git-receive-pack") {
		return nil, "", ErrProtocol
	}
	return op.bindResolved(ctx, policy, slot)
}

func (op *Operation) bindResolved(ctx context.Context, policy RepositoryPolicy, slot pb.RepoSlot) (*repository, string, error) {
	if policy == nil {
		return nil, "", ErrProtocol
	}
	if err := op.mux.guard(); err != nil {
		return nil, "", err
	}
	req, e := policy.ResolveRepository(ctx, op.Start(), op.MetaAuthEpoch(), slot)
	if e != nil {
		return nil, "", e
	}
	if req == nil || req.Slot != slot {
		return nil, "", os.ErrPermission
	}
	req = proto.Clone(req).(*pb.BindRepoRequest)
	if err := bindID(op.start.OpId, req); err != nil {
		return nil, "", err
	}
	if !validPart(req.Space) || !validPart(req.RepoName) || !clean(req.RepoId) {
		return nil, "", os.ErrPermission
	}
	p := op.start.Principal
	write := req.Mode == pb.AccessMode_ACCESS_MODE_READ_WRITE
	// Hide out-of-scope repositories even when write permission is also missing.
	if req.Space != p.Space || p.ScopedRepoName != "" && p.ScopedRepoName != req.RepoName || !slices.Contains(p.AllowedActions, "read") {
		return nil, "", bindFailure{status: 404}
	}
	if write && (p.WorkspaceReadOnly || !slices.Contains(p.AllowedActions, "write")) || req.CreateIfMissing && !slices.Contains(p.AllowedActions, "create") {
		return nil, "", bindFailure{status: 403}
	}
	route, routeErr := ParseSmart(op.start)
	if routeErr == nil {
		if slot != pb.RepoSlot_REPO_SLOT_PRIMARY || route.Repo != req.RepoName || write != (route.Receive && !route.Discovery || req.CreateIfMissing) {
			return nil, "", os.ErrPermission
		}
		if req.CreateIfMissing {
			if _, err := OwnerDiscovery(op.start); err != nil {
				return nil, "", err
			}
		}
	}
	repo, e := op.mux.bind(ctx, req, routeErr == nil && route.Discovery)
	if e == nil && repo.writable {
		if auth, ok := policy.(RefPolicy); ok {
			repo.refs = func(c context.Context, source string, intent receive.Intent) (map[receive.Update]RefDecision, error) {
				if !validPublicationSource(op.start.PushIntent, source, intent) {
					return nil, ErrProtocol
				}
				return auth.AuthorizeRefs(c, op.Start(), op.MetaAuthEpoch(), req.RepoId, source, slices.Clone(intent.Updates))
			}
		}
	}
	return repo, req.Space + "/" + req.RepoName, e
}

func (op *Operation) Repository(ctx context.Context, policy RepositoryPolicy, slot pb.RepoSlot) (*gitstore.RepoSession, error) {
	repo, name, e := op.bind(ctx, policy, slot)
	if e != nil {
		return nil, e
	}
	session, e := gitstore.BindRepository(name, repo)
	if e != nil {
		repo.Close()
	}
	return session, e
}

type response struct {
	mu                sync.Mutex
	started, finished bool
}

func (op *Operation) Respond(status int, headers map[string]*pb.HeaderValues) error {
	op.res.mu.Lock()
	defer op.res.mu.Unlock()
	if op.res.started || status < 200 || status > 599 {
		return ErrProtocol
	}
	for name, h := range headers {
		if !httpguts.ValidHeaderFieldName(name) || h == nil {
			return ErrProtocol
		}
		switch strings.ToLower(name) {
		case "connection", "transfer-encoding", "upgrade", "trailer", "keep-alive", "proxy-connection":
			return ErrProtocol
		}
		for _, v := range h.Values {
			if !httpguts.ValidHeaderFieldValue(v) {
				return ErrProtocol
			}
		}
	}
	op.res.started = true
	head := proto.Clone(&pb.HttpResponseHead{StatusCode: int32(status), Headers: headers}).(*pb.HttpResponseHead)
	return op.mux.send(&pb.AGSFrame{Payload: &pb.AGSFrame_HttpResponseHead{HttpResponseHead: head}})
}

func (op *Operation) WriteBody(data []byte, final bool) error {
	op.res.mu.Lock()
	defer op.res.mu.Unlock()
	if !op.res.started || op.res.finished {
		return ErrProtocol
	}
	for len(data) > 0 || final {
		n := min(op.mux.frame, len(data))
		end := final && n == len(data)
		e := op.mux.send(&pb.AGSFrame{Payload: &pb.AGSFrame_HttpResponseChunk{HttpResponseChunk: &pb.HttpResponseChunk{Data: append([]byte(nil), data[:n]...), Eof: end}}})
		if e != nil {
			return e
		}
		if end {
			op.res.finished = true
			break
		}
		data = data[n:]
	}
	return nil
}

func (r *response) complete() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.finished }

func validPart(s string) bool {
	return clean(s) && s != "." && s != ".." && !strings.ContainsAny(s, "/\\")
}
