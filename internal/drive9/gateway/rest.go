package gateway

import (
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

// RESTRequest identifies a candidate route, never a grant. Owner must be
// checked against the trusted space or its stored owner login before use.
type RESTRequest struct {
	Route, Owner, Repo, Branch string
	Number                     int64
}

var (
	ErrNotFound       = errors.New("resource not found")
	ErrNotImplemented = errors.New("unsupported route")
)

const repoPath = "/api/v3/repos/{owner}/{repo}"

// Match the reserved protection suffix before the ordinary branch wildcard.
var restRoutes = [...]string{
	"GET /api/v3/user/repos",
	"POST /api/v3/user/repos",
	"GET " + repoPath,
	"GET " + repoPath + "/branches",
	"GET " + repoPath + "/branches/*/protection",
	"PUT " + repoPath + "/branches/*/protection",
	"DELETE " + repoPath + "/branches/*/protection",
	"GET " + repoPath + "/branches/*",
	"GET " + repoPath + "/git/ref/heads/*",
	"GET " + repoPath + "/git/refs/heads/*",
	"POST " + repoPath + "/git/refs",
	"PATCH " + repoPath + "/git/refs/heads/*",
	"DELETE " + repoPath + "/git/refs/heads/*",
	"POST " + repoPath + "/pulls",
	"GET " + repoPath + "/pulls",
	"GET " + repoPath + "/pulls/{number}",
	"PUT " + repoPath + "/pulls/{number}/merge",
}

// RESTRoutes exports the contract for route audits. The dispatcher still
// rejects every operation without a handler.
func RESTRoutes() []string { return append([]string(nil), restRoutes[:]...) }

// ParseREST accepts the path after Drive9 has removed the space prefix.
// Never clean, unescape or resolve an ambiguous segment a second time.
func ParseREST(method, path string) (RESTRequest, error) {
	if !strings.HasPrefix(path, "/api/v3/") || strings.HasSuffix(path, "/") || strings.ContainsAny(path, "%\\?#\x00\r\n") {
		return RESTRequest{}, ErrNotFound
	}
	var r RESTRequest
	if tail, ok := strings.CutPrefix(path, "/api/v3/repos/"); ok {
		owner, rest, found := strings.Cut(tail, "/")
		repo, suffix, more := strings.Cut(rest, "/")
		if !found || !validPart(owner) || !CanonicalRepoName(repo) || more && suffix == "" {
			return RESTRequest{}, ErrNotFound
		}
		r.Owner, r.Repo = owner, repo
		path = repoPath
		if more {
			path += "/" + suffix
		}
	}
	for _, route := range restRoutes {
		verb, pattern, _ := strings.Cut(route, " ")

		if prefix, suffix, ok := strings.Cut(pattern, "*"); ok {
			tail, ok := strings.CutPrefix(path, prefix)
			if !ok {
				continue
			}
			branch, ok := strings.CutSuffix(tail, suffix)
			if !ok {
				continue
			}
			if !ValidShortBranch(branch) {
				return RESTRequest{}, ErrNotFound
			}
			r.Branch = branch
		} else if prefix, suffix, ok := strings.Cut(pattern, "{number}"); ok {
			tail, ok := strings.CutPrefix(path, prefix)
			if !ok {
				continue
			}
			raw, ok := strings.CutSuffix(tail, suffix)
			if !ok || strings.Contains(raw, "/") {
				continue
			}
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || n <= 0 || strconv.FormatInt(n, 10) != raw {
				return RESTRequest{}, ErrNotFound
			}
			r.Number = n
		} else if pattern != path {
			continue
		}
		if method != verb {
			continue
		}
		r.Route = route
		return r, nil
	}
	return RESTRequest{}, ErrNotImplemented
}

const RepoList = "GET /api/v3/user/repos"

// RESTRead admits only implemented GETs.
func RESTRead(s *pb.SessionStart) (RESTRequest, error) {
	h, p := s.GetHttpRequest(), s.GetPrincipal()
	r, err := ParseREST(h.GetMethod(), h.GetPath())
	if err != nil {
		return RESTRequest{}, err
	}
	switch r.Route {
	case RepoList:
		if p == nil || !validSpace(p.Space) || s.PushIntent != nil || h.HasBody || h.ContentLength > 0 {
			return RESTRequest{}, ErrDenied
		}
		if p.SubjectType != "workspace_owner" && p.ScopedRepoName == "" {
			return RESTRequest{}, ErrNotImplemented
		}
		if !slices.Contains(p.AllowedActions, "read") || p.ScopedRepoName != "" && !CanonicalRepoName(p.ScopedRepoName) {
			return RESTRequest{}, ErrDenied
		}
		r.Owner, r.Repo = p.Space, p.ScopedRepoName
		return r, nil
	case "GET " + repoPath + "/pulls", "GET " + repoPath + "/pulls/{number}", "GET " + repoPath + "/branches", "GET " + repoPath + "/branches/*/protection", "GET " + repoPath, "GET " + repoPath + "/branches/*", "GET " + repoPath + "/git/ref/heads/*", "GET " + repoPath + "/git/refs/heads/*":
	default:
		return RESTRequest{}, ErrNotImplemented
	}
	if p == nil || !validSpace(p.Space) || s.PushIntent != nil || h.HasBody || h.ContentLength > 0 {
		return RESTRequest{}, ErrDenied
	}
	if p.ScopedRepoName != "" && p.ScopedRepoName != r.Repo || !slices.Contains(p.AllowedActions, "read") {
		return RESTRequest{}, ErrNotFound
	}
	return r, nil
}

// RepoCreate identifies the route before reading the name from the body.
// The requested name and the actual directory grant are checked at bind.
func RepoCreate(s *pb.SessionStart) bool {
	h := s.GetHttpRequest()
	return h.GetMethod() == "POST" && h.GetPath() == "/api/v3/user/repos"
}

func CheckRepoCreate(s *pb.SessionStart) error {
	p := s.GetPrincipal()
	if !RepoCreate(s) || p == nil || s.PushIntent != nil || p.WorkspaceReadOnly ||
		!slices.Contains(p.AllowedActions, "read") || !slices.Contains(p.AllowedActions, "write") || !slices.Contains(p.AllowedActions, "create") {
		return ErrDenied
	}
	_, err := ForegroundSubject(s)
	return err
}

func ValidShortBranch(short string) bool {
	if short == "" || strings.HasPrefix(short, "refs/") || len("refs/heads/")+len(short) > 1024 || plumbing.NewBranchReferenceName(short).Validate() != nil {
		return false
	}
	for i := 0; i < len(short); i++ {
		if short[i] <= 0x20 || short[i] >= 0x7f {
			return false
		}
	}
	return true
}

// RESTSession validates implemented repository routes before admission.
func RESTSession(s *pb.SessionStart) (RESTRequest, error) {
	h := s.GetHttpRequest()
	if h.GetMethod() == "GET" {
		return RESTRead(s)
	}
	r, err := ParseREST(h.Method, h.Path)
	if err != nil {
		return RESTRequest{}, err
	}
	if !r.ProtectionWrite() && !r.RefWrite() && !r.Pull() {
		return RESTRequest{}, ErrNotImplemented
	}
	p := s.GetPrincipal()
	if p == nil || !validSpace(p.Space) || s.PushIntent != nil {
		return RESTRequest{}, ErrDenied
	}
	if p.ScopedRepoName != "" && p.ScopedRepoName != r.Repo || !slices.Contains(p.AllowedActions, "read") {
		return RESTRequest{}, ErrNotFound
	}
	if p.WorkspaceReadOnly || !slices.Contains(p.AllowedActions, "write") {
		return RESTRequest{}, ErrDenied
	}
	return r, nil
}

func (r RESTRequest) ProtectionWrite() bool {
	return r.Route == "PUT "+repoPath+"/branches/*/protection" || r.Route == "DELETE "+repoPath+"/branches/*/protection"
}

func (r RESTRequest) RefWrite() bool {
	switch r.Route {
	case "POST " + repoPath + "/git/refs", "PATCH " + repoPath + "/git/refs/heads/*", "DELETE " + repoPath + "/git/refs/heads/*":
		return true
	}
	return false
}

func (r RESTRequest) Pull() bool {
	switch r.Route {
	case "GET " + repoPath + "/pulls", "GET " + repoPath + "/pulls/{number}", "POST " + repoPath + "/pulls", "PUT " + repoPath + "/pulls/{number}/merge":
		return true
	}
	return false
}
