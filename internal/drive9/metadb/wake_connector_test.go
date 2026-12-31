package metadb

import (
	"database/sql"
	"errors"
	"testing"
)

func TestWakeConnector(t *testing.T) {
	f := &fake{t: t}
	db := sql.OpenDB(wakeConnector{f})
	defer db.Close()
	ctx := t.Context()
	for _, q := range []string{gate, dueWakeAfterDue + " LIMIT 1", setDue, "SELECT * FROM outbox_wakeup"} {
		if _, err := db.QueryContext(ctx, q, 1, 2); !errors.Is(err, errScope) {
			t.Fatal(q, err)
		}
	}
	if _, err := db.BeginTx(ctx, nil); !errors.Is(err, errScope) {
		t.Fatal(err)
	}
	if f.prepares != 0 {
		t.Fatal("unexpected prepare")
	}
	if _, err := db.ExecContext(ctx, dueWakeAfterDue, 1, -1, 2); !errors.Is(err, errScope) {
		t.Fatal(err)
	}
	for _, args := range [][]any{{-1, -1, 2}, {64, -1, 2}, {"1", -1, 2}, {1, -1, 0}, {1, -2, 10}} {
		if _, err := db.QueryContext(ctx, dueWakeAfterDue, args...); !errors.Is(err, errScope) {
			t.Fatal(args, err)
		}
	}
	for _, tc := range []struct {
		query string
		args  []any
	}{
		{dueWakeSameDue, []any{0, -1, "t"}},
		{dueWakeSameDue, []any{0, 1, ""}},
		{dueWakeSameTenant, []any{0, 1, "t", ""}},
		{dueWakeSameTenant, []any{0, 1, 99, "ws"}},
	} {
		if _, err := db.QueryContext(ctx, tc.query, tc.args...); !errors.Is(err, errScope) {
			t.Fatal(tc, err)
		}
	}
	if f.queries != 0 || f.execs != 0 {
		t.Fatal("unexpected driver call")
	}
	for _, bucket := range []int{0, 63} {
		var k wakeKey
		if err := db.QueryRowContext(ctx, dueWakeAfterDue, bucket, -1, 2).Scan(&k.tenant, &k.fs, &k.due); err != nil || k.scope != (scope{"t", "ws"}) {
			t.Fatal(k, err)
		}
	}
}
