package gateway

import (
	"strconv"
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
)

// RESTRequest identifies a candidate route, never a grant. Owner must be
// checked against the trusted space or its stored owner login before use.
type RESTRequest struct {
	Route, Owner, Repo, Branch string
	Number                     int64
}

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
	if !strings.HasPrefix(path, "/api/v3/") || strings.ContainsAny(path, "%\\?#\x00\r\n") {
		return RESTRequest{}, ErrDenied
	}
	var r RESTRequest
	if tail, ok := strings.CutPrefix(path, "/api/v3/repos/"); ok {
		owner, rest, found := strings.Cut(tail, "/")
		repo, suffix, more := strings.Cut(rest, "/")
		if !found || !validPart(owner) || !canonicalBase(repo) || more && suffix == "" {
			return RESTRequest{}, ErrDenied
		}
		r.Owner, r.Repo = owner, repo
		path = repoPath
		if more {
			path += "/" + suffix
		}
	}
	for _, route := range restRoutes {
		verb, pattern, _ := strings.Cut(route, " ")
		if method != verb {
			continue
		}
		if prefix, suffix, ok := strings.Cut(pattern, "*"); ok {
			tail, ok := strings.CutPrefix(path, prefix)
			if !ok {
				continue
			}
			branch, ok := strings.CutSuffix(tail, suffix)
			if !ok {
				continue
			}
			if branch == "" || plumbing.NewBranchReferenceName(branch).Validate() != nil {
				return RESTRequest{}, ErrDenied
			}
			r.Branch = branch
		} else if prefix, suffix, ok := strings.Cut(pattern, "{number}"); ok {
			tail, ok := strings.CutPrefix(path, prefix)
			if !ok {
				continue
			}
			raw, ok := strings.CutSuffix(tail, suffix)
			if !ok {
				continue
			}
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || n <= 0 || strconv.FormatInt(n, 10) != raw {
				return RESTRequest{}, ErrDenied
			}
			r.Number = n
		} else if pattern != path {
			continue
		}
		r.Route = route
		return r, nil
	}
	return RESTRequest{}, ErrDenied
}
