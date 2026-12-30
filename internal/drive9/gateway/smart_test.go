package gateway

import (
	"strings"
	"testing"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

func discovery() *pb.SessionStart {
	return &pb.SessionStart{Scope: &pb.WorkspaceScope{TenantId: "t", FsId: "ws", FsGeneration: 1}, Principal: &pb.VerifiedPrincipal{SubjectType: "workspace_owner", SubjectId: "drive9_owner:ws", AllowedActions: []string{"read", "write", "create"}, Space: "gs1", ScopedRepoName: "demo"}, HttpRequest: &pb.HttpRequestMeta{Method: "GET", Path: "/gs1/demo.git/info/refs", RawQuery: "service=git-receive-pack"}}
}
func TestSmartRoutes(t *testing.T) {
	for _, service := range []string{"git-upload-pack", "git-receive-pack"} {
		for _, method := range []string{"GET", "POST"} {
			for _, scope := range []string{"", "demo"} {
				s := discovery()
				s.Principal.ScopedRepoName = scope
				h := s.HttpRequest
				h.RawQuery = "service=" + service
				if method == "POST" {
					h.Method = method
					h.Path = "/gs1/demo.git/" + service
					h.RawQuery = ""
					h.HasBody = true
				}
				r, e := ParseSmart(s)
				if e != nil || r.Repo != "demo" || r.Space != "gs1" || r.Discovery != (method == "GET") || r.Receive != (service == "git-receive-pack") {
					t.Fatal(r, e)
				}
				if _, e := OwnerDiscovery(s); (e == nil) != (r.Discovery && r.Receive) {
					t.Fatal(method, service, scope, e)
				}
			}
		}
	}
}
func TestOwnerDiscoveryRejects(t *testing.T) {
	for _, name := range []string{"readonly", "type", "subject", "scope", "space", "query", "body", "intent", "method", "create", "read", "write"} {
		s := discovery()
		switch name {
		case "readonly":
			s.Principal.WorkspaceReadOnly = true
		case "type":
			s.Principal.SubjectType = "credential_lineage"
			s.Principal.SubjectId = "oidc:owner"
		case "subject":
			s.Principal.SubjectId = "drive9_owner:other"
		case "scope":
			s.Principal.ScopedRepoName = "else"
		case "space":
			s.Principal.Space = "gs2"
		case "query":
			s.HttpRequest.RawQuery += "&service=git-upload-pack"
		case "body":
			s.HttpRequest.HasBody = true
		case "intent":
			s.PushIntent = &pb.FrozenPushIntent{}
		case "method":
			s.HttpRequest.Method = "HEAD"
		default:
			s.Principal.AllowedActions = nil
			for _, a := range []string{"read", "write", "create"} {
				if a != name {
					s.Principal.AllowedActions = append(s.Principal.AllowedActions, a)
				}
			}
		}
		if _, e := OwnerDiscovery(s); e != ErrDenied {
			t.Error(name, e)
		}
	}
}
func TestSmartBase(t *testing.T) {
	for _, base := range []string{"", "A", "a..b", ".", "a%20", "a.", "a.git", "a.wiki", "a/b", "a\\b", "_x", strings.Repeat("a", 64), "a", "a.b-c_1", strings.Repeat("z", 63)} {
		s := discovery()
		s.Principal.ScopedRepoName = ""
		s.HttpRequest.Path = "/gs1/" + base + ".git/info/refs"
		_, e := OwnerDiscovery(s)
		if (e == nil) != (base == "a" || base == "a.b-c_1" || len(base) == 63) {
			t.Error(base, e)
		}
	}
}
