package gateway

import (
	"context"
	"errors"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"os"
	"testing"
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

func TestRESTBindResponse(t *testing.T) {
	s, w, _, st := setup(t, func(ctx context.Context, op *Operation) error {
		_, err := op.mux.bind(ctx, &pb.BindRepoRequest{Slot: 1, RepoId: "2", Space: "space", RepoName: "demo", Mode: pb.AccessMode_ACCESS_MODE_READ_ONLY}, false)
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
