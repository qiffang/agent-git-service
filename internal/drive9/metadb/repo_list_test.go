package metadb

import (
	"context"
	"database/sql"
	"testing"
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
