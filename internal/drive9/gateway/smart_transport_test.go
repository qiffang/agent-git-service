package gateway

import (
	"context"
	"io"
	"testing"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

func TestSmartEndpoints(t *testing.T) {
	for _, tc := range []string{"discovery", "upload", "push", "missing intent", "extra intent", "invalid protocol", "scope", "read only", "other route"} {
		t.Run(tc, func(t *testing.T) {
			_, w, a, start := setup(t, func(context.Context, *Operation) error { panic("unused") })
			start.HttpRequest = &pb.HttpRequestMeta{Method: "GET", Path: "/space/demo.git/info/refs", RawQuery: "service=git-receive-pack"}
			switch tc {
			case "upload", "push", "missing intent":
				service := "git-receive-pack"
				if tc == "upload" {
					service = "git-upload-pack"
				}
				if tc == "push" {
					start.PushIntent = &pb.FrozenPushIntent{}
				}
				start.HttpRequest = &pb.HttpRequestMeta{Method: "POST", Path: "/space/demo.git/" + service, ContentLength: 4, HasBody: true, Headers: map[string]*pb.HeaderValues{"Content-Type": {Values: []string{"application/x-" + service + "-request"}}}}
			case "extra intent":
				start.PushIntent = &pb.FrozenPushIntent{}
			case "invalid protocol":
				start.HttpRequest.Headers = map[string]*pb.HeaderValues{"Git-Protocol": {Values: []string{"bad\n"}}}
			case "scope":
				start.Principal.ScopedRepoName = "other"
			case "read only":
				start.Principal.WorkspaceReadOnly = true
			case "other route":
				start.HttpRequest.Path = "/api"
			}
			var dispatched bool
			var ep *Endpoints
			var err error
			ep, err = (Transport{}).SmartEndpoints("test", a, "localhost:12345", func(ctx context.Context, op *Operation, s *Server, b pb.Drive9GitBackendClient) error {
				dispatched = true
				if s != ep.Gateway || b == nil || op.Start().OpId != start.OpId {
					t.Fatal("wrong dispatch dependencies")
				}
				if start.HttpRequest.HasBody {
					if _, err := io.Copy(io.Discard, op); err != nil {
						return err
					}
				}
				if err := op.Respond(200, nil); err != nil {
					return err
				}
				return op.WriteBody(nil, true)
			})
			if err != nil {
				t.Fatal(err)
			}
			defer ep.Listener.Stop()
			defer ep.Backend.Close()
			if start.HttpRequest.HasBody {
				w.body("data", true)
			}

			if err := ep.Gateway.Handle(w); err != nil {
				t.Fatal(err)
			}
			want := tc == "discovery" || tc == "upload" || tc == "push"
			if dispatched != want || (a.admitted.Load() == 1) != want {
				t.Fatal(dispatched, a.admitted.Load())
			}
			if !want && (<-w.out).GetRejected().GetHttpStatus() != 403 {
				t.Fatal("expected denial")
			}
		})
	}
}

func TestSmartEndpointsConfiguration(t *testing.T) {
	dispatch := func(context.Context, *Operation, *Server, pb.Drive9GitBackendClient) error {
		panic("unexpected dispatch")
	}
	for _, name := range []string{"authority", "handler", "token", "backend", "partial TLS"} {
		t.Run(name, func(t *testing.T) {
			var a Authority = new(auth)
			h := dispatch
			token, backend := "test", "localhost:12345"
			var tr Transport
			switch name {
			case "authority":
				a = nil
			case "handler":
				h = nil
			case "token":
				token = ""
			case "backend":
				backend = ""
			case "partial TLS":
				tr.CAFile = "ca"
			}
			if ep, err := tr.SmartEndpoints(token, a, backend, h); err != ErrProtocol || ep != nil {
				t.Fatal(ep, err)
			}
		})
	}
}
