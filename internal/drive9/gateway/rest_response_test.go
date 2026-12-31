package gateway

import (
	"context"
	"errors"
	"os"
	"testing"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

func TestRESTBindFailure(t *testing.T) {
	for code, want := range map[string]int{"ERR_REPO_READ_REQUIRED": 404, "ERR_REPO_NOT_FOUND": 404, "ERR_REPO_WRITE_REQUIRED": 403, "ERR_REPO_CREATE_REQUIRED": 403, "ERR_WORKSPACE_READ_ONLY": 403, "ERR_REPO_FROZEN": 403, "ERR_AUTH_EPOCH_MISMATCH": 403, "ERR_PACKED_REFS_UNSUPPORTED": 403, "ERR_REPO_WRITE_BUSY": 409, "ERR_COMMIT_UNKNOWN": 503, "": 503, "private detail": 503} {
		err := failedBind(code)
		if !errors.Is(err, os.ErrPermission) || RESTStatus(err) != want {
			t.Error(code, err)
		}
	}
	if RESTStatus(context.DeadlineExceeded) != 504 || RESTStatus(errors.New("internal")) != 503 {
		t.Fatal("backend classification")
	}
}

func TestRESTResponse(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
	}{
		{200, `"private detail"`}, {204, ""}, {404, `{"error":"Not Found","message":"Not Found"}`}, {503, `{"error":"Service Unavailable","message":"Service Unavailable"}`},
	} {
		s, w, _, st := setup(t, func(ctx context.Context, op *Operation) error {
			return op.RespondREST(tc.status, "private detail")
		})
		st.HttpRequest = &pb.HttpRequestMeta{Method: "GET", Path: "/api/v3/user/repos"}
		done := run(s, w)
		h := w.next(t).GetHttpResponseHead()
		if int(h.GetStatusCode()) != tc.status {
			t.Fatal(h)
		}
		if tc.status != 204 && h.Headers["Content-Type"].GetValues()[0] != "application/json; charset=utf-8" {
			t.Fatal(h)
		}
		var body string
		for {
			c := w.next(t).GetHttpResponseChunk()
			if c == nil {
				t.Fatal("missing chunk")
			}
			body += string(c.Data)
			if c.Eof {
				break
			}
		}
		if err := <-done; err != nil || body != tc.body {
			t.Fatal(err, body)
		}
	}
}

type restBindPolicy struct{ req *pb.BindRepoRequest }

func (p restBindPolicy) ResolveRepository(context.Context, *pb.SessionStart, uint64, pb.RepoSlot) (*pb.BindRepoRequest, error) {
	return p.req, nil
}

func TestRESTLocalBindDenial(t *testing.T) {
	for _, tc := range []struct {
		name string
		want int32
	}{
		{"space", 404}, {"scope", 404}, {"read", 404}, {"read before write", 404}, {"write", 403}, {"readonly", 403}, {"create", 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &pb.BindRepoRequest{Slot: 1, RepoId: "2", Space: "space", RepoName: "demo", Mode: pb.AccessMode_ACCESS_MODE_READ_ONLY}
			s, w, _, st := setup(t, func(ctx context.Context, op *Operation) error {
				repo, err := op.Repository(ctx, restBindPolicy{req}, 1)
				if repo != nil || !errors.Is(err, os.ErrPermission) {
					return ErrProtocol
				}
				return op.RespondREST(RESTStatus(err), nil)
			})
			st.HttpRequest = &pb.HttpRequestMeta{Method: "GET", Path: "/api/v3/repos/space/demo"}
			st.Limits.MaxFrameBytes = 256
			if tc.want == 403 || tc.name == "read before write" {
				req.Mode = pb.AccessMode_ACCESS_MODE_READ_WRITE
				st.HttpRequest = &pb.HttpRequestMeta{Method: "POST", Path: "/api/v3/repos/space/demo/git/refs"}
			}
			switch tc.name {
			case "space":
				req.Space = "other"
			case "scope":
				st.Principal.ScopedRepoName = "other"
			case "read":
				st.Principal.AllowedActions = []string{"write"}
			case "read before write":
				st.Principal.AllowedActions = nil
			case "write":
				st.Principal.AllowedActions = []string{"read"}
			case "readonly":
				st.Principal.WorkspaceReadOnly = true
			case "create":
				req.CreateIfMissing = true
				st.HttpRequest.Path = "/api/v3/user/repos"
			}
			done := run(s, w)
			// The first frame after Started must be the response, never BindRepo.
			if f := w.next(t); f.GetHttpResponseHead().GetStatusCode() != tc.want {
				t.Fatal(f)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRESTBindResponse(t *testing.T) {
	s, w, _, st := setup(t, func(ctx context.Context, op *Operation) error {
		_, err := op.Repository(ctx, restBindPolicy{&pb.BindRepoRequest{Slot: 1, RepoId: "2", Space: "space", RepoName: "demo", Mode: pb.AccessMode_ACCESS_MODE_READ_ONLY}}, 1)
		if !errors.Is(err, os.ErrPermission) {
			return ErrProtocol
		}
		return op.RespondREST(RESTStatus(err), nil)
	})
	st.HttpRequest = &pb.HttpRequestMeta{Method: "GET", Path: "/api/v3/repos/space/demo"}
	st.Limits.MaxFrameBytes = 256
	done := run(s, w)
	b := w.next(t).GetBindRepo()
	if b.GetReqSeq() != 1 {
		t.Fatal(b)
	}
	w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_BindRepoResponse{BindRepoResponse: &pb.BindRepoResponse{ReqSeq: 1, Slot: 1, ErrorCode: "ERR_REPO_READ_REQUIRED", Errno: 13}}}
	if h := w.next(t).GetHttpResponseHead(); h.GetStatusCode() != 404 {
		t.Fatal(h)
	}
	if c := w.next(t).GetHttpResponseChunk(); !c.GetEof() || string(c.Data) != `{"error":"Not Found","message":"Not Found"}` {
		t.Fatal(c)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestCreateStatus(t *testing.T) {
	for _, code := range []string{"ERR_REPO_READ_REQUIRED", "ERR_REPO_WRITE_REQUIRED", "ERR_REPO_CREATE_REQUIRED", "ERR_PERMISSION_DENIED", "ERR_AUTH_EPOCH_MISMATCH", "ERR_SESSION_READ_ONLY"} {
		if CreateStatus(failedBind(code)) != 403 {
			t.Error(code)
		}
	}
	for code, status := range map[string]int{"ERR_REPO_WRITE_BUSY": 409, "ERR_REPO_NOT_FOUND": 404, "unknown": 503} {
		if CreateStatus(failedBind(code)) != status {
			t.Error(code)
		}
	}
}
