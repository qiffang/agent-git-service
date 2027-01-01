package gateway

import (
	"slices"
	"strings"
	"testing"
)

func TestRESTRoutes(t *testing.T) {
	const base = "/api/v3/repos/{owner}/{repo}"
	want := []string{"GET /api/v3/user/repos", "POST /api/v3/user/repos"}
	for _, entry := range []string{"GET ", "GET /branches", "GET /branches/*", "GET /branches/*/protection", "PUT /branches/*/protection", "DELETE /branches/*/protection", "GET /git/ref/heads/*", "GET /git/refs/heads/*", "POST /git/refs", "PATCH /git/refs/heads/*", "DELETE /git/refs/heads/*", "POST /pulls", "GET /pulls", "GET /pulls/{number}", "PUT /pulls/{number}/merge"} {
		verb, suffix, _ := strings.Cut(entry, " ")
		want = append(want, verb+" "+base+suffix)
	}
	got := append([]string(nil), restRoutes[:]...)
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatal(got)
	}
	got[0] = ""
	replace := strings.NewReplacer("{owner}", "owner-gs1", "{repo}", "demo", "*", "feature/topic", "{number}", "17")
	for _, pattern := range want {
		method, path, _ := strings.Cut(replace.Replace(pattern), " ")
		r, err := ParseREST(method, path)
		if err != nil || r.Route != pattern || strings.Contains(pattern, base) && (r.Owner != "owner-gs1" || r.Repo != "demo") || strings.Contains(pattern, "*") && r.Branch != "feature/topic" || strings.Contains(pattern, "{number}") && r.Number != 17 {
			t.Error(pattern, r, err)
		}
	}
}

func TestRESTUnknown(t *testing.T) {
	for _, target := range []string{"GET /api/graphql", "GET /api/v3/user/repos/", "GET /api/v3/repos/../demo", "GET /api/v3/repos/gs1/demo.git", "GET /api/v3/repos/gs1/demo/", "GET /api/v3/repos/gs1/demo/branches/../x", "GET /api/v3/repos/gs1/demo/branches/a%2Fb", "GET /api/v3/repos/gs1/demo/git/refs/tags/v1", "GET /api/v3/repos/gs1/demo/pulls/01", "GET /api/v3/repos/gs1/demo/pulls/0", "PUT /api/v3/repos/gs1/demo/pulls/9223372036854775808/merge", "PATCH /api/v3/repos/gs1/demo/branches/main/protection", "DELETE /api/v3/repos/gs1/demo", "HEAD /api/v3/user/repos"} {
		method, path, _ := strings.Cut(target, " ")
		if r, e := ParseREST(method, path); e == nil || r != (RESTRequest{}) {
			t.Error(target, r, e)
		}
	}
}

func TestRESTBranchBounds(t *testing.T) {
	const base = "/api/v3/repos/gs1/demo/branches/"
	for _, method := range []string{"GET", "PUT", "DELETE"} {
		for _, name := range []string{"refs/heads/main", "中文", strings.Repeat("x", 1014), "a\x7f"} {
			if _, err := ParseREST(method, base+name+"/protection"); err != ErrNotFound {
				t.Fatal(method, name, err)
			}
		}
		if _, err := ParseREST(method, base+strings.Repeat("x", 1013)+"/protection"); err != nil {
			t.Fatal(method, err)
		}
	}
}
