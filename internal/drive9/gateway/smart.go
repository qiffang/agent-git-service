package gateway

import (
	"regexp"
	"slices"
	"strings"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

var baseName = regexp.MustCompile("^[a-z0-9][a-z0-9._-]{0,62}$")

func canonicalBase(name string) bool {
	return baseName.MatchString(name) && !strings.Contains(name, "..") && !strings.HasSuffix(name, ".") && !strings.HasSuffix(name, ".git") && !strings.HasSuffix(name, ".wiki")
}

// SmartRequest contains only the four canonical Smart HTTP routes. The
// request grants no membership or branch access on its own.
type SmartRequest struct {
	Space, Repo        string
	Discovery, Receive bool
}

func ParseSmart(start *pb.SessionStart) (SmartRequest, error) {
	p, h := start.GetPrincipal(), start.GetHttpRequest()
	if p == nil || h == nil || !validPart(p.Space) || strings.Contains(p.Space, "%") {
		return SmartRequest{}, ErrDenied
	}
	tail, ok := strings.CutPrefix(h.Path, "/"+p.Space+"/")
	name, endpoint, found := strings.Cut(tail, "/")
	repo, suffix := strings.CutSuffix(name, ".git")
	if !ok || !found || !suffix || !canonicalBase(repo) || p.ScopedRepoName != "" && p.ScopedRepoName != repo || !slices.Contains(p.AllowedActions, "read") {
		return SmartRequest{}, ErrDenied
	}
	r := SmartRequest{Space: p.Space, Repo: repo}
	switch {
	case h.Method == "GET" && endpoint == "info/refs" && !h.HasBody && h.ContentLength <= 0:
		r.Discovery = true
		endpoint, ok = strings.CutPrefix(h.RawQuery, "service=")
		if !ok {
			return SmartRequest{}, ErrDenied
		}
	case h.Method == "POST" && h.RawQuery == "":
	default:
		return SmartRequest{}, ErrDenied
	}
	switch endpoint {
	case "git-upload-pack":
	case "git-receive-pack":
		if p.WorkspaceReadOnly || !slices.Contains(p.AllowedActions, "write") {
			return SmartRequest{}, ErrDenied
		}
		r.Receive = true
	default:
		return SmartRequest{}, ErrDenied
	}
	return r, nil
}

// OwnerDiscovery allows enrollment only during push discovery. The server
// can narrow an owner credential to one repository before the first push.
func OwnerDiscovery(start *pb.SessionStart) (SmartRequest, error) {
	sub, e := ForegroundSubject(start)
	if e != nil || sub.Type != "workspace_owner" || !slices.Contains(start.Principal.AllowedActions, "create") {
		return SmartRequest{}, ErrDenied
	}
	r, e := ParseSmart(start)
	if e != nil || !r.Receive || !r.Discovery || start.PushIntent != nil {
		return SmartRequest{}, ErrDenied
	}
	return r, nil
}
