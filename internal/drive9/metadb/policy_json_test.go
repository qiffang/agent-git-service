package metadb

import (
	"testing"
	"time"
)

func TestPolicyJSON(t *testing.T) {
	who := actor{login: "Alice", teams: []string{"dev"}}
	for _, raw := range []string{`{"users":[" alice "]}`, `{"teams":["DEV"]}`, `{"apps":["dev"]}`, `{}`} {
		var b branchGuard
		names, e := b.parse(who, raw, `{"required_approving_review_count":0,"bypass_pull_request_allowances":`+raw+`}`, `{"checks":[{"name":"test"},{"context":"build"}],"contexts":["build"]}`)
		hit := raw == `{"users":[" alice "]}` || raw == `{"teams":["DEV"]}`
		if e != nil || !names["test"] || !names["build"] || len(names) != 2 || !b.needsReview || b.restricted != (raw != "{}") || b.listed != hit || b.reviewBypass != hit {
			t.Fatal(raw, b, names, e)
		}
	}
	for _, raw := range []string{`{"users":["alice",""]}`, `{"teams":[1]}`, `{"apps":[" "]}`, `{"users":null}`, `{"users":[],"users":[]}`, `{"Users":[]}`, `{"x":0}`, `{}{}`, `[]`, `{"teams":["\ud800"]}`} {
		var b branchGuard
		if _, err := b.parse(who, raw, "", ""); err == nil {
			t.Fatal(raw)
		}
	}
	for _, raw := range []string{"", "null", " {} ", "{\"require_code_owner_reviews\":true}"} {
		var b branchGuard
		if _, err := b.parse(who, "", raw, ""); err != nil || b.needsReview != (raw != "" && raw != "null") {
			t.Fatal(raw, b, err)
		}
	}
}
func TestConditions(t *testing.T) {
	for _, tc := range []struct {
		target, pattern, ref string
		want                 bool
	}{
		{"branch", "~DEFAULT_BRANCH", "refs/heads/main", true}, {"branch", "~ALL", "refs/tags/main", false},
		{"tag", "refs/tags/v?", "refs/tags/v1", true}, {"tag", "v?", "refs/tags/v12", false},
		{"branch", "dev/*", "refs/heads/dev/a/b", false}, {"branch", "dev/**", "refs/heads/dev/a/b", true},
		{"branch", "a.b", "refs/heads/axb", false}, {"branch", "a?b", "refs/heads/a/b", false},
	} {
		re, err := compilePattern(tc.target, "main", tc.pattern)
		if err != nil || re.MatchString(tc.ref) != tc.want {
			t.Fatal(tc, re, err)
		}
	}
	for _, v := range []string{"", "~UNKNOWN", "~DEFAULT_BRANCH", "refs/heads/main", "[v]", "a\\b", "***"} {
		if _, e := compilePattern("tag", "main", v); e == nil {
			t.Fatal(v)
		}
	}
	const good = `{"ref_name":{"include":["~ALL"],"exclude":["dev/**"]}}`
	const rule = `[{"type":"update"}]`
	s, e := parseSet("branch", "active", good, rule, "main")
	if e != nil || s.matches("refs/heads/dev/x") || !s.matches("refs/heads/main") {
		t.Fatal(e)
	}
	for _, v := range []string{"disabled", "evaluate"} {
		if s, e := parseSet("tag", v, "", "", "main"); e != nil || len(s.rules) != 0 {
			t.Fatal(v, e)
		}
	}
	for _, v := range [][4]string{
		{"bad", "disabled", good, rule}, {"tag", "bad", good, rule}, {"branch", "active", `{"ref_name":{}}`, rule}, {"branch", "active", `{"ref_name":{"include":["~ALL"],"bad":[]}}`, rule},
		{"branch", "active", good, `[{"type":"made_up"}]`}, {"branch", "active", good, `[{"type":"update","bypass":true}]`}, {"branch", "active", good, `[{"type":"required_status_checks"}]`},
	} {
		if _, e := parseSet(v[0], v[1], v[2], v[3], "main"); e == nil {
			t.Fatal(v)
		}
	}
}
func TestLatestPassed(t *testing.T) {
	now := time.Unix(10, 0)
	later := now.Add(time.Microsecond)
	if latestPassed(time.Time{}, true, time.Time{}, true) || latestPassed(now, true, now, false) || latestPassed(now, false, now, true) || !latestPassed(now, true, now, true) || !latestPassed(now, false, later, true) || !latestPassed(later, true, now, false) {
		t.Fatal("wrong status precedence")
	}
}
