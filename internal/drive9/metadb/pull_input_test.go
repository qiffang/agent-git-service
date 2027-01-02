package metadb

import (
	"fmt"
	"strings"
	"testing"
)

func TestPullInput(t *testing.T) {
	for _, tc := range []struct {
		head, extra string
		code        int
	}{
		{"a", "", 0}, {"alice:a", `,"head_repo":"alice/demo"`, 0}, {"a", `,"head_repo":"demo"`, 0}, {"bob:a", "", 422}, {"alice:main", "", 422}, {"refs/heads/a", "", 422}, {"a", `,"head_repo":"other"`, 422}, {"a", `,"head_repo":null`, 422}, {"a", `,"title":"x"`, 422}, {"a", `,"Body":""`, 422}, {"a", `,"other":1`, 422}, {"a", `,"body":"\u0000"`, 422},
	} {
		body := fmt.Sprintf(`{"title":" test ","base":"main","head":%q%s}`, tc.head, tc.extra)
		got, code := parsePull([]byte(body), "alice", "demo")
		if code != tc.code || code == 0 && (got.Head != "a" || got.Title != "test") {
			t.Fatal(tc, got, code)
		}
	}
	for _, n := range []int{0, 1} {
		body := fmt.Sprintf(`{"title":%q,"body":%q,"base":"main","head":"a"}`, strings.Repeat("x", 256), strings.Repeat("b", 65536+n))
		if _, code := parsePull([]byte(body), "alice", "demo"); (code == 0) != (n == 0) {
			t.Fatal(n, code)
		}
	}
}
func TestMergeInput(t *testing.T) {
	for _, raw := range []string{`[]`, `null`, `"s"`, `{`} {
		if _, code := parseMerge([]byte(raw)); code != 400 {
			t.Fatal(raw, code)
		}
		if _, code := parsePull([]byte(raw), "a", "b"); code != 400 {
			t.Fatal(raw, code)
		}
	}
	for _, raw := range []string{`{"merge_method":"fast_forward"}`, `{"sha":""}`, `{"commit_title":"\n"}`, `{"commit_message":null}`, `{"sha":1}`, `{"foo":1}`, `{"sha":"","sha":""}`, `{"commit_message":"` + strings.Repeat("a", 32769) + `"}`} {
		if _, code := parseMerge([]byte(raw)); code != 422 {
			t.Fatal(len(raw), code)
		}
	}
	for _, raw := range []string{`{}`, `{"merge_method":"merge","commit_message":"` + strings.Repeat("a", 32768) + `","sha":"` + strings.Repeat("b", 40) + `"}`} {
		if _, code := parseMerge([]byte(raw)); code != 0 {
			t.Fatal(code)
		}
	}
}
func TestPullPageInput(t *testing.T) {
	if p, c := parsePullPage(""); c != 0 || p.state != "open" || p.size != 30 {
		t.Fatal(p, c)
	}
	if p, c := parsePullPage("state=all&page=1&per_page=100&before=9"); c != 0 || p != (pullPage{"all", 9, 100}) {
		t.Fatal(p, c)
	}
	for _, raw := range []string{"page=2", "page=01", "state=merged", "before=0", "before=9223372036854775808", "per_page=101", "per_page=-1", "state=open&state=open", "unknown=x", "%"} {
		if _, code := parsePullPage(raw); code != 422 {
			t.Fatal(raw, code)
		}
	}
}
