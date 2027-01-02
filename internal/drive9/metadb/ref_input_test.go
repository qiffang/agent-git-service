package metadb

import (
	"strings"
	"testing"
)

func TestRefInput(t *testing.T) {
	sha := strings.Repeat("a", 40)
	post := `{"ref":"refs/heads/topic/one","sha":"` + sha + `"}`
	patch := `{"sha":"` + sha + `"}`
	for _, tc := range []struct {
		method, body string
		code         int
		force        bool
	}{
		{"POST", post, 0, false}, {"PATCH", patch, 0, false}, {"PATCH", patch[:len(patch)-1] + `,"force":true}`, 0, true},
		{"POST", patch, 422, false}, {"PATCH", post, 422, false}, {"POST", post + "{}", 400, false}, {"PATCH", "{", 400, false},
		{"POST", strings.Replace(post, "heads", "tags", 1), 422, false}, {"POST", strings.Replace(post, "topic/one", "a..b", 1), 422, false},
		{"POST", strings.Replace(post, "topic/one", "refs/heads/a", 1), 422, false},
		{"POST", strings.Replace(post, "}", `,"force":false}`, 1), 422, false},
		{"PATCH", strings.Replace(patch, "}", `,"force":null}`, 1), 422, false},
		{"PATCH", strings.Replace(patch, "}", `,"foo":false}`, 1), 422, false},
		{"PATCH", strings.Replace(patch, "{", `{"sha":"bad",`, 1), 422, false},
		{"PATCH", strings.Replace(patch, "sha", "SHA", 1), 422, false},
		{"PATCH", strings.Replace(patch, sha, strings.ToUpper(sha), 1), 422, false},
		{"PATCH", strings.Replace(patch, sha, sha[:39], 1), 422, false},
		{"PATCH", strings.Replace(patch, sha, strings.Repeat("0", 40), 1), 422, false},
	} {
		got, code := refInput(tc.method, "topic/one", []byte(tc.body))
		if code != tc.code || code == 0 && (got.branch != "topic/one" || got.target.String() != sha || got.force != tc.force) {
			t.Fatal(tc, got, code)
		}
	}
}

func TestRefInputNonObject(t *testing.T) {
	for _, method := range []string{"POST", "PATCH"} {
		for _, body := range []string{"", "  ", "[]", "null", "\"x\"", " 1", "true"} {
			if _, code := refInput(method, "main", []byte(body)); code != 400 {
				t.Fatal(method, body, code)
			}
		}
		if _, code := refInput(method, "main", []byte("  {}")); code != 422 {
			t.Fatal(method, code)
		}
	}
}
