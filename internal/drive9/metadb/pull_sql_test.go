package metadb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"strings"
	"testing"
)

type collisionRows struct {
	*row
	left int
}

func (r *collisionRows) Next(dst []driver.Value) error {
	if r.left == 0 {
		return io.EOF
	}
	r.left--
	copy(dst, r.data)
	return nil
}

func TestPullState(t *testing.T) {
	s, f := fixture(t, "")
	p := pull{Number: 1, State: "open", Head: pullRef{"topic", strings.Repeat("1", 40)}, Base: pullRef{"main", strings.Repeat("2", 40)}}
	f.owner = &ownerRows{pr: p}
	run := func(fn func(context.Context, policyRead) error) error {
		return s.run(t.Context(), scope{"t", "ws"}, func(c context.Context, tx *sql.Tx) error { return fn(c, policyRead{tx, scope{"t", "ws"}, 10}) })
	}
	for _, mode := range []string{"merged", "unknown", "partial", "zero", "stale", "collision", "overflow pull", "author", "stage", "resolve"} {
		f.fail = mode
		bad := p
		switch mode {
		case "merged":
			bad.Merged = true
		case "unknown":
			bad.State = "unknown"
		case "partial":
			bad.pending = "old"
		case "zero":
			bad.Base.SHA = zeroOID
		case "stale":
			bad.head = p.Head.SHA
		}
		f.owner.pr = bad
		e := run(func(c context.Context, q policyRead) error {
			switch mode {
			case "collision":
				_, e := q.openPair(c, "different", "main")
				return e
			case "overflow pull":
				_, e := q.createPull(c, p, 1, 1)
				return e
			case "author":
				_, e := q.createPull(c, p, 0, 1)
				return e
			case "stage":
				return q.stage(c, p, 1)
			case "resolve":
				_, e := q.resolve(c, p, true, 1)
				return e
			}
			_, e := readPull(q.row(c, pullByNumber, 10, 1))
			return e
		})
		if e != errState {
			t.Fatal(mode, e)
		}
	}
	for _, mode := range []string{"checks", "tie"} {
		f.fail = mode
		if err := run(func(c context.Context, q policyRead) error {
			ok, e := q.mergeAllowed(c, actor{role: writeRole}, pushFacts{ready: true, defaultBranch: "main"}, "main", p.Base.SHA, true)
			if ok != (mode == "checks") {
				t.Error(mode, ok, e)
			}
			return e
		}); err != nil {
			t.Fatal(err)
		}
	}
	f.fail = ""
	f.owner.pr = pull{}
	if err := run(func(c context.Context, q policyRead) error {
		old := p
		old.Merged = true
		old.State = "closed"
		old.pending = "old"
		old.MergeSHA = p.Head.SHA
		got, e := q.createPull(c, old, 1, 1)
		if got != p {
			t.Error(got)
		}
		return e
	}); err != nil {
		t.Fatal(err)
	}
}
