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
	for _, q := range []string{gate, dueWake + " LIMIT 1", setDue, "SELECT * FROM outbox_wakeup"} {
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
	if _, err := db.ExecContext(ctx, dueWake, 1, 2); !errors.Is(err, errScope) {
		t.Fatal(err)
	}
	for _, args := range [][]any{{-1, 2}, {64, 2}, {"1", 2}, {1, 0}} {
		if _, err := db.QueryContext(ctx, dueWake, args...); !errors.Is(err, errScope) {
			t.Fatal(args, err)
		}
	}
	if f.queries != 0 || f.execs != 0 {
		t.Fatal("unexpected driver call")
	}
	for _, bucket := range []int{0, 63} {
		var k scope
		if err := db.QueryRowContext(ctx, dueWake, bucket, 2).Scan(&k.tenant, &k.fs); err != nil || k != (scope{"t", "ws"}) {
			t.Fatal(k, err)
		}
	}
}
