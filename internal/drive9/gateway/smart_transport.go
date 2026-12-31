package gateway

import (
	"context"
	"strings"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

// Reject incompatible routes before metadata admission can enroll an owner.
// POST bodies and the exact frozen updates are still checked during dispatch.
type smartAuthority struct{ Authority }

func (a smartAuthority) Admit(ctx context.Context, st *pb.SessionStart) (uint64, error) {
	r, err := ParseSmart(st)
	if err != nil {
		h := st.GetHttpRequest()
		// Keep Smart HTTP authorization failures distinct from REST misses.
		_, tail, _ := strings.Cut(strings.TrimPrefix(h.GetPath(), "/"), "/")
		name, endpoint, _ := strings.Cut(tail, "/")
		if strings.HasSuffix(name, ".git") && (endpoint == "info/refs" || endpoint == "git-upload-pack" || endpoint == "git-receive-pack") {
			return 0, ErrDenied
		}
		if RepoCreate(st) {
			if err := CheckRepoCreate(st); err != nil {
				return 0, err
			}
		} else if _, err := RESTSession(st); err != nil {
			return 0, err
		}
		return a.Authority.Admit(ctx, st)
	}
	if (r.Receive && !r.Discovery) != (st.PushIntent != nil) {
		return 0, ErrDenied
	}
	if r.Discovery {
		if _, err := (&Operation{start: st}).cgiRequest(0); err != nil {
			return 0, ErrDenied
		}
	}
	return a.Authority.Admit(ctx, st)
}

// SmartEndpoints binds recovery to this listener's signer and configured
// backend. Serving starts only after both dependencies have been initialized.
func (t Transport) SmartEndpoints(token string, a Authority, backend string, dispatch func(context.Context, *Operation, *Server, pb.Drive9GitBackendClient) error) (*Endpoints, error) {
	if a == nil || dispatch == nil {
		return nil, ErrProtocol
	}
	var server *Server
	var client pb.Drive9GitBackendClient
	endpoints, err := t.Endpoints(token, smartAuthority{a}, func(ctx context.Context, op *Operation) error {
		return dispatch(ctx, op, server, client)
	}, backend)
	if err != nil {
		return nil, err
	}
	server = endpoints.Gateway
	client = pb.NewDrive9GitBackendClient(endpoints.Backend)
	return endpoints, nil
}
