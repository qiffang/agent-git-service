package metadb

import (
	"context"
	"database/sql"
	"testing"

	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
)

func TestRepoPage(t *testing.T) {
	for _, tc := range []struct {
		name, repo, after, fail string
		id                      int64
		size, want              int
	}{
		{"owner", "", "", "", 0, 100, 1},
		{"cursor", "", "demo", "", 0, 1, 0},
		{"scoped", "demo", "a", "", 10, 30, 1},
		{"filtered", "demo", "demo", "", 10, 30, 0},
		{"disabled", "demo", "", "disabled", 10, 30, 0},
		{"missing", "demo", "", "empty", 10, 30, 0},
		{"wrong binding", "demo", "", "", 11, 30, -1},
		{"missing binding", "demo", "", "", 0, 30, -1},
		{"oversized", "", "", "", 0, 101, -1},
		{"zero", "", "", "", 0, 0, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, f, _, _ := creationSetup(t)
			f.fail = tc.fail
			k := scope{"t", "ws"}
			err := d.a.run(t.Context(), k, func(ctx context.Context, tx *sql.Tx) error {
				page, e := (policyRead{tx: tx, k: k}).repoPage(ctx, readTarget{space: "gs1", owner: 9, id: tc.id, name: tc.repo}, "https://host/git/gs1", tc.after, tc.size)
				if tc.want < 0 {
					if e != errState {
						t.Fatalf("expected invalid state, got %v", e)
					}
					return nil
				}
				if e != nil {
					return e
				}
				if page == nil || len(page) != tc.want || len(page) == 1 && page[0].(map[string]any)["clone_url"] != "https://host/git/gs1/demo.git" {
					t.Fatalf("page: %v", page)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRepoCursor(t *testing.T) {
	for _, tc := range []struct {
		raw, after string
		size       int
	}{
		{"", "", 30}, {"after=demo&page=1&per_page=100", "demo", 100}, {"per_page=1", "", 1},
		{"page=2", "", 0}, {"page=0", "", 0}, {"after=bad.git", "", 0}, {"after=x&after=y", "", 0}, {"per_page=0", "", 0}, {"per_page=101", "", 0}, {"per_page=", "", 0}, {"after=%", "", 0},
	} {
		after, size, e := repoCursor(tc.raw)
		if (e != nil) != (tc.size == 0) || size != tc.size || after != tc.after {
			t.Fatal(tc, after, size, e)
		}
	}
}

func TestEmptyListPin(t *testing.T) {
	for _, tc := range []struct{ kind, id string }{
		{"workspace_owner", "drive9_owner:ws"}, {"scoped_api_key", "drive9_apikey:k"}, {"credential_lineage", "issuer:key"},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			s, f := fixture(t, "unmapped list")
			d := &ownerRows{epoch: 7, next: 9, subjectType: tc.kind, subjectID: tc.id}
			if tc.kind == "workspace_owner" {
				d.subjectID = "drive9_owner:ws:gs1"
			}
			f.owner = d
			a, _ := s.SmartAuthority()
			st := ownerStart()
			st.Principal.SubjectType, st.Principal.SubjectId = tc.kind, tc.id
			if tc.kind == "scoped_api_key" {
				st.Principal.ApiKeyId = "k"
			}
			st.HttpRequest.Path = "/api/v3/user/repos"
			st.HttpRequest.RawQuery = ""
			epoch, err := a.Admit(t.Context(), st)
			if err != nil || epoch != 7 {
				t.Fatal(epoch, err)
			}
			if err = a.Check(t.Context(), st, epoch); err != nil {
				t.Fatal(err)
			}
			if d.pin != 0 || d.session != st.SessionId || d.user != 0 || d.owner != 0 || d.next != 9 || d.sequenceLocks != 0 || d.login != "" {
				t.Fatal(*d)
			}
			st.HttpRequest.Path = "/api/v3/repos/gs1/demo"
			if err = a.Check(t.Context(), st, epoch); err != gateway.ErrDenied {
				t.Fatal(err)
			}
			st.HttpRequest.Path = "/api/v3/user/repos"
			d.owner, d.enabled = 9, true
			if err = a.Check(t.Context(), st, epoch); err != gateway.ErrDenied {
				t.Fatal(err)
			}
			d.enabled = false
			if err = a.Check(t.Context(), st, epoch); err != gateway.ErrDenied {
				t.Fatal(err)
			}
		})
	}
}
