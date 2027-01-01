package metadb

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"google.golang.org/protobuf/proto"
)

// Scripted driver exercises database/sql's prepare and transaction path.
type fake struct {
	wakes                                                                                 []wakeKey
	job                                                                                   *jobRows
	owner                                                                                 *ownerRows
	ownerTx                                                                               ownerRows
	fixture                                                                               *initRows
	working                                                                               initRows
	grant                                                                                 []byte
	t                                                                                     *testing.T
	prepares, execs, queries, locks, updates, records, claims, commits, rollbacks, checks int
	fail                                                                                  string
}

func (f *fake) Driver() driver.Driver { return blockedDriver{} }

func (f *fake) Connect(context.Context) (driver.Conn, error) { return f, nil }

func (f *fake) Close() error { return nil }

func (f *fake) Prepare(string) (driver.Stmt, error) { panic("legacy prepare") }

func (f *fake) Begin() (driver.Tx, error) { panic("legacy begin") }

func (f *fake) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	if f.fixture != nil {
		f.working = *f.fixture
	}
	if f.owner != nil {
		f.ownerTx = *f.owner
	}
	f.locks = 0
	return f, nil
}

func (f *fake) Commit() error {
	if f.fixture != nil {
		*f.fixture = f.working
	}
	if f.owner != nil {
		*f.owner = f.ownerTx
	}
	f.commits++
	if f.fail == "lost" {
		return io.EOF
	}
	return nil
}

func (f *fake) Rollback() error {
	f.rollbacks++
	if f.fail == "lost" {
		return io.EOF
	}
	return nil
}

func (f *fake) PrepareContext(_ context.Context, q string) (driver.Stmt, error) {
	f.prepares++
	return &stmt{f, q}, nil
}

type stmt struct {
	f *fake
	q string
}

func (s *stmt) Close() error { return nil }

func (s *stmt) NumInput() int { return strings.Count(s.q, "?") }

func (s *stmt) Exec([]driver.Value) (driver.Result, error) { panic("legacy exec") }

func (s *stmt) Query([]driver.Value) (driver.Rows, error) { panic("legacy query") }

func (s *stmt) ExecContext(_ context.Context, args []driver.NamedValue) (driver.Result, error) {
	f := s.f
	f.execs++
	if s.q == expireSessions {
		if len(args) != 3 || args[2].Value.(int64) <= 0 {
			f.t.Fatal("invalid expiry")
		}
		if f.fail == expireSessions {
			return nil, io.EOF
		}
		return driver.RowsAffected(0), nil
	}
	if f.job != nil {
		return f.job.exec(s.q, args)
	}
	if f.owner != nil {
		return f.ownerExec(s.q, args)
	}
	if f.fixture != nil {
		return f.apply(s.q, args)
	}
	switch s.q {
	case putPending, advanceSession, putProtection, replaceProtection, deleteProtection, setDue, seedWake:
		if s.q == advanceSession && args[3].Value != strings.Repeat("a", 64) {
			f.t.Error("noncanonical session ID")
		}
		if f.locks != 16 {
			f.t.Error("policy before gates")
		}
		if f.fail == s.q {
			return nil, io.ErrUnexpectedEOF
		}
		if s.q == replaceProtection || s.q == advanceSession && f.fail == "stale pin" {
			return driver.RowsAffected(0), nil
		}
	case advance:
		if f.locks != 16 || args[4].Value != int64(f.updates) || args[0].Value != int64(8) {
			f.t.Error("write order", args)
		}
		f.updates++
		if f.fail == "partial" && f.updates == 8 {
			return driver.RowsAffected(0), nil
		}
	case claim:
		if f.locks != 1 {
			f.t.Fatal("claim without one gate lock", f.locks)
		}
		if f.claims == 0 {
			f.grant = bytes.Clone(args[10].Value.([]byte))
		}
		f.claims++
		if f.claims > 1 {
			return nil, &mysql.MySQLError{Number: 1062}
		}
	case record:
		if f.updates != 16 {
			f.t.Error("record before gates")
		}
		f.records++
	default:
		f.t.Fatal(s.q)
	}
	return driver.RowsAffected(1), nil
}

type row struct {
	data []driver.Value
	done bool
}

func (r *row) Columns() []string { return make([]string, len(r.data)) }

func (r *row) Close() error { return nil }

func (r *row) Next(dst []driver.Value) error {
	if r.done {
		return io.EOF
	}
	copy(dst, r.data)
	r.done = true
	return nil
}

func (s *stmt) QueryContext(_ context.Context, args []driver.NamedValue) (driver.Rows, error) {
	f := s.f
	f.queries++
	if f.wakes != nil {
		return f.wakePage(s.q, args), nil
	}
	if f.job != nil && s.q != isolation {
		return f.job.read(s.q)
	}
	if f.owner != nil && s.q != isolation {
		return f.ownerQuery(s.q, args)
	}
	if f.fixture != nil && s.q != isolation {
		return f.lookup(s.q, args)
	}
	r := &row{}
	switch s.q {
	case dueJobs:
		if args[2].Value != "pending" || args[3].Value != int64(99) {
			f.t.Fatal(args)
		}
		r.data = []driver.Value{"policy:op", int64(3)}
		if f.fail == "invalid job" {
			r.data[1] = int64(0)
		}
	case dueWakeAfterDue:
		r.data = []driver.Value{"t", "ws", int64(1)}
	case lockChange:
		r.data = []driver.Value{7, false, 3, false}
		r.done = f.fail != "conflict"
	case lockProtection:
		r.data = []driver.Value{1}
		r.done = strings.HasPrefix(f.fail, "absent") || f.fail == putProtection
	case lockBusinessRepo:
		r.data = []driver.Value{1, "demo", "owner-gs1/demo", "refs/heads/main", strings.HasSuffix(f.fail, "archived"), strings.HasSuffix(f.fail, "disabled")}
	case lockDue:
		r.data = []driver.Value{false, 0}
		r.done = f.fail == seedWake
	case isolation:
		r.data = []driver.Value{"READ-COMMITTED", "pessimistic"}
		if f.fail == "isolation" {
			r.data[0] = "REPEATABLE-READ"
		}
	case lockGate, gate:
		if s.q == lockGate {
			if !strings.HasPrefix(f.fail, "session") && args[2].Value != int64(f.locks) {
				f.t.Error("lock order", args)
			}
			f.locks++
		}
		r.data = []driver.Value{int64(7), strings.HasPrefix(f.fail, "deleted"), int64(3)}
		if f.fail == "overflow" {
			r.data[0] = int64(math.MaxInt64)
		}
		if f.fail == "session-missing" {
			r.done = true
		}
		if f.fail == "missing" && f.locks == 8 {
			r.done = true
		}
		if f.fail == "skew" && f.locks == 8 {
			r.data[0] = int64(8)
		}
	case change:
		r.data = []driver.Value{int64(6), false, int64(3), false}
		r.done = !strings.HasPrefix(f.fail, "prior")
		if f.fail == "prior-newer" {
			r.data[0] = int64(9)
		}
		if f.fail == "deleted-replay" {
			r.done = false
			r.data = []driver.Value{int64(7), true, int64(3), false}
		}
	case ownerSpace:
		r.data = []driver.Value{int64(9), true, int64(3)}
	case mapping, pinned:
		if s.q == pinned && !bytes.Equal(f.grant, args[9].Value.([]byte)) {
			r.done = true
		}
		r.data = []driver.Value{int64(9)}
		if f.fail == "remap" && s.q == pinned {
			r.data[0] = int64(10)
		}
		if f.fail == "session-zero" {
			r.data[0] = int64(0)
		}
		if f.fail == "unmapped" || f.fail == "no-pin" && s.q == pinned {
			r.done = true
		}
	default:
		f.t.Fatal(s.q)
	}
	return r, nil
}

func (f *fake) Authorize(_ context.Context, _ *pb.SessionStart, u int64, epoch uint64) error {
	if u != 9 || epoch != 7 || f.commits == 0 {
		f.t.Error("wrong identity")
	}
	f.checks++
	if f.fail == "session-denied" {
		return gateway.ErrDenied
	}
	if f.fail == "session-fault" {
		return io.EOF
	}
	return nil
}

func fixture(t *testing.T, fail string) (*Store, *fake) {
	f := &fake{t: t, fail: fail}
	s := &Store{db: sql.OpenDB(connector{f})}
	t.Cleanup(func() { s.Close() })
	return s, f
}

func TestEpoch(t *testing.T) {
	for _, name := range []string{"ok", "isolation", "deleted", "skew", "missing", "prior", "prior-newer", "prior-conflict", "overflow", "deleted-replay", "deleted-again", "partial", "lost", "delete", "generation"} {
		t.Run(name, func(t *testing.T) {
			s, f := fixture(t, name)
			b := &pb.CoordinateAuthEpochRequest{TenantId: "t", FsId: "ws", FsGeneration: 3, ChangeId: "chg", BumpMetaEpoch: true, MarkFsDeleted: name == "delete" || name == "prior-conflict" || name == "deleted-again"}
			if name == "generation" {
				b.FsGeneration++
			}
			out, e := s.Bump(t.Context(), b)
			switch name {
			case "ok", "delete":
				if e != nil || out.GetMetaAuthEpoch() != 8 || out.GetFsDeleted() != b.MarkFsDeleted || f.commits != 1 || f.records != 1 {
					t.Fatal(out, e, f)
				}
			case "deleted", "deleted-again":
				if e != nil || !out.GetFsDeleted() || out.GetMetaAuthEpoch() != 8 || f.records != 1 || f.updates != 16 {
					t.Fatal(out, e, f)
				}
			case "deleted-replay":
				if e != nil || !out.GetFsDeleted() || out.GetMetaAuthEpoch() != 7 || f.updates != 0 {
					t.Fatal(out, e, f)
				}
			case "prior":
				if e != nil || out.GetMetaAuthEpoch() != 6 || f.updates != 0 {
					t.Fatal(out, e)
				}
			default:
				if e == nil || out != nil || name != "lost" && f.rollbacks != 1 {
					t.Fatal(out, e, f)
				}
			}
		})
	}
}

func TestAdmission(t *testing.T) {
	s, f := fixture(t, "session")
	a, e := s.WithPolicy(f)
	if e != nil {
		t.Fatal(e)
	}
	ctx := t.Context()
	req := &pb.SessionStart{SessionId: strings.Repeat("a", 64), OpId: "o", Scope: &pb.WorkspaceScope{TenantId: "t", FsId: "ws", FsGeneration: 3, DataAuthEpoch: 1}, Principal: &pb.VerifiedPrincipal{SubjectType: "credential_lineage", SubjectId: "iam:x", Space: "space"}, Limits: &pb.SessionLimits{DeadlineUnixMs: time.Now().Add(time.Minute).UnixMilli()}}
	epoch, e := a.Admit(ctx, req)
	if e != nil || epoch != 7 || f.locks != 0 || f.claims != 1 || f.commits != 2 {
		t.Fatal(epoch, e)
	}
	if e := a.Check(ctx, req, epoch); e != nil || f.locks != 0 {
		t.Fatal(e)
	}
	if _, e := a.Admit(ctx, req); !errors.Is(e, gateway.ErrDenied) {
		t.Fatal(e)
	}
	if e := a.Check(ctx, req, 6); !errors.Is(e, gateway.ErrDenied) {
		t.Fatal(e)
	}
	for _, f.fail = range []string{"deleted", "unmapped", "remap", "no-pin"} {
		if e := a.Check(ctx, req, epoch); !errors.Is(e, gateway.ErrDenied) {
			t.Fatal(e)
		}
	}
	if f.checks != 2 {
		t.Fatal(f.checks)
	}
}

func TestGuard(t *testing.T) {
	s, f := fixture(t, "")
	ctx := t.Context()
	if _, e := s.db.PrepareContext(ctx, gate); !errors.Is(e, errScope) {
		t.Fatal(e)
	}
	k := scope{"t", "ws"}
	e := s.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		for _, bad := range []string{strings.Replace(gate, "tenant_id=? AND ", "", 1), strings.Replace(gate, "fs_id=? AND ", "", 1), gate + " OR TRUE", gate + "; SELECT 1", gate + " UNION " + gate} {
			if _, e := tx.PrepareContext(ctx, bad); !errors.Is(e, errScope) {
				t.Fatal(e)
			}
		}
		if f.prepares != 1 {
			t.Fatal("unapproved prepare")
		}
		st, e := tx.PrepareContext(ctx, gate)
		if e != nil {
			return e
		}
		defer st.Close()
		for _, bad := range []scope{{"other", "ws"}, {"t", "other"}} {
			if _, e := st.QueryContext(ctx, bad.tenant, bad.fs, 0); !errors.Is(e, errScope) {
				t.Fatal(e)
			}
			if _, e := st.QueryContext(context.WithValue(ctx, scopeKey{}, bad), "t", "ws", 0); !errors.Is(e, errScope) {
				t.Fatal(e)
			}
			if _, e := tx.ExecContext(ctx, advance, 2, false, bad.tenant, bad.fs, 0); !errors.Is(e, errScope) {
				t.Fatal(e)
			}
		}
		for _, bad := range []scope{{"x", "ws"}, {"t", "x"}} {
			if _, e := tx.ExecContext(ctx, moveMarker, 2, bad.tenant, bad.fs, 3); !errors.Is(e, errScope) {
				t.Fatal(e)
			}
		}
		if _, e := tx.QueryContext(ctx, moveMarker, 2, "t", "ws", 3); !errors.Is(e, errScope) {
			t.Fatal(e)
		}
		for _, test := range []struct {
			sql    string
			read   bool
			offset int
			args   []any
		}{
			{lockPullNumber, true, 0, []any{"t", "ws", 1}},
			{advancePullNumber, false, 1, []any{2, "t", "ws", 1, 1}},
			{insertPull, false, 0, []any{"t", "ws", 1, 1, "open", pairHash("a", "b"), false, "title", "", "a", "b", "x", "y", "", 1, "", "", "", "", 1, 1, 0}},
			{pullByNumber, true, 0, []any{"t", "ws", 1, 1}},
			{pullByState, true, 0, []any{"t", "ws", 1, "open", 9, 30}},
			{pullList, true, 0, []any{"t", "ws", 1, 9, 30}},
			{pullByPair, true, 0, []any{"t", "ws", 1, "open", pairHash("a", "b")}},
			{stageMerge, false, 5, []any{"op", "m", "h", "b", 1, "t", "ws", 1, 1, "open", ""}},
			{resolveMerge, false, 11, []any{"open", false, "h", "b", "", "", "", "", "", 1, 0, "t", "ws", 1, 1, "open", "op", "m", "h", "b"}},
			{listRepos, true, 0, []any{"t", "ws", 9, false, "demo", 30}}, {scopedRepo, true, 0, []any{"t", "ws", 9, "demo"}},
			{userQuery, true, 0, []any{"t", "ws", 1}},
			{repoQuery, true, 0, []any{"t", "ws", 1}},
			{collabQuery, true, 0, []any{"t", "ws", 1, 2}},
			{orgQuery, true, 0, []any{"t", "ws", 1, 2}},
			{membersQuery, true, 0, []any{"t", "ws", 1}},
			{teamQuery, true, 0, []any{"t", "ws", 1}},
			{grantQuery, true, 0, []any{"t", "ws", 1, 2}},
			{branchQuery, true, 0, []any{"t", "ws", 1, "main"}},
			{rulesQuery, true, 0, []any{"t", "ws", 1}},
			{statusQuery, true, 0, []any{"t", "ws", 1, strings.Repeat("1", 40), "test"}},
			{runQuery, true, 0, []any{"t", "ws", 1, strings.Repeat("1", 40), "test"}},
			{lockUser, true, 0, []any{"t", "ws", 9}},
			{insertUser, false, 0, []any{"t", "ws", 9, "User", "owner-gs1"}},
			{lockBusinessRepo, true, 0, []any{"t", "ws", 11}},
			{insertBusinessRepo, false, 0, []any{"t", "ws", 11, 9, "demo", "owner-gs1/demo", "main", false, false}},
			{lookupRepo, true, 0, []any{"t", "ws", "gs1", "demo"}},
			{insertRepo, false, 0, []any{"t", "ws", "gs1", "demo", 3, 11, "create:op", false, "main"}},
			{retryRepo, false, 2, []any{"create:retry", "develop", "t", "ws", "gs1", "demo", 3, 11, "create:op", false}},
			{finishRepo, false, 1, []any{true, "t", "ws", "gs1", "demo", 3, 11, "create:op", false}},
			{ownerSpace, true, 0, []any{"t", "ws", "gs1"}},
			{lockOwner, true, 0, []any{"t", "ws", "gs1"}},
			{insertOwner, false, 0, []any{"t", "ws", "gs1", 3, 9, true}},
			{insertSubject, false, 0, []any{"t", "ws", "workspace_owner", "drive9_owner:ws", 9, 3}},
			{incrementSequence, false, 1, []any{10, "t", "ws", "user", 9}},
		} {
			for i := -1; i < 2; i++ {
				args := append([]any(nil), test.args...)
				read := test.read
				if i < 0 {
					read = !read
				} else {
					args[test.offset+i] = "wrong"
				}
				var err error
				if read {
					_, err = tx.QueryContext(ctx, test.sql, args...)
				} else {
					_, err = tx.ExecContext(ctx, test.sql, args...)
				}
				if !errors.Is(err, errScope) {
					t.Fatal(test.sql, i, err)
				}
			}
		}
		if f.queries != 1 || f.execs != 0 {
			t.Fatal("rejected bindings reached driver")
		}
		return nil
	})
	if e != nil {
		t.Fatal(e)
	}
}

func TestOpenSettings(t *testing.T) {
	for _, dsn := range []string{"", "/db?multiStatements=true", "/db?interpolateParams=true"} {
		if _, e := Open(dsn); e == nil {
			t.Fatal("invalid configuration accepted")
		}
	}
	s, e := Open("/db")
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if s.db.Stats().MaxOpenConnections != 64 || s.scheduler.Stats().MaxOpenConnections != 2 || cap(s.wakeCh) != 1 {
		t.Fatal("pool limit")
	}
	if _, e := s.WithPolicy(nil); e == nil {
		t.Fatal("nil policy")
	}
}

func TestAuditShape(t *testing.T) {
	for _, q := range []string{expireSessions, lockPullNumber, advancePullNumber, insertPull, pullByNumber, pullByPair, pullList, pullByState, stageMerge, resolveMerge, dueJobs, lockPolicyJob, updatePolicyJob, firstDue, ensureWake, lockChange, putPending, advanceSession, lockProtection, putProtection, replaceProtection, deleteProtection, lockDue, setDue, listRepos, scopedRepo, userQuery, repoQuery, collabQuery, orgQuery, membersQuery, teamQuery, grantQuery, branchQuery, rulesQuery, statusQuery, runQuery, lockUser, insertUser, lockBusinessRepo, insertBusinessRepo, lookupRepo, insertRepo, retryRepo, finishRepo, ownerSpace, lockOwner, insertSubject, insertOwner, incrementSequence, gate, lockGate, mapping, pinned, claim, advance, record, change, isolation, seedGate, lockMarker, seedMarker, moveMarker, lockSequence, seedSequence, lockWake, seedWake, tombReceipt} {
		if audit(q) != nil {
			t.Error(q)
		}
	}
	for _, q := range []string{
		pullList + " OFFSET ?", pullByState + " OFFSET ?", pullByPair + " OFFSET ?", strings.Replace(pullByPair, pairHint, " USE INDEX (by_state_num)", 1), dueJobs + " OFFSET ?", firstDue + " OFFSET ?", ensureWake + " ON DUPLICATE KEY UPDATE bucket=?", deleteProtection + " OR TRUE", deleteProtection + " LIMIT 1", listRepos + " OFFSET ?", strings.Replace(listRepos, "name>?", "name>=?", 1), strings.Replace(gate, "auth_epoch", "?", 1),
		strings.Replace(gate, "auth_epoch", "(SELECT user_id FROM ags_subjects)", 1),
		strings.Replace(gate, "perm_gates", "(SELECT * FROM perm_gates) AS x", 1),
		strings.Replace(gate, "perm_gates", "perm_gates JOIN ags_sessions ON 1=1", 1),
		strings.Replace(gate, "tenant_id", "x.tenant_id", 1),
		"WITH x AS (SELECT * FROM ags_sessions) " + gate,
		gate + " HAVING EXISTS (SELECT 1 FROM ags_sessions)",
		gate + " OR TRUE", gate + " UNION " + gate, gate + "; " + gate,
		strings.Replace(advance, "perm_gates", "perm_gates,ags_sessions", 1),
		strings.Replace(advance, "auth_epoch", "TENANT_ID", 1),
		strings.Replace(claim, "user_id", "FS_ID", 1),
	} {
		if !errors.Is(audit(q), errScope) {
			t.Error(q)
		}
	}
}

func TestDriverTransactionBoundaries(t *testing.T) {
	for _, commit := range []bool{false, true} {
		f := &fake{t: t, fail: "lost"}
		c := &connection{raw: f}
		ctx := context.WithValue(t.Context(), scopeKey{}, scope{"t", "ws"})
		tx, e := c.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(sql.LevelReadCommitted)})
		if e != nil {
			t.Fatal(e)
		}
		read, e := c.PrepareContext(ctx, gate)
		if e != nil {
			t.Fatal(e)
		}
		defer read.Close()
		write, e := c.PrepareContext(ctx, advance)
		if e != nil {
			t.Fatal(e)
		}
		defer write.Close()
		args := []driver.NamedValue{{Value: "t"}, {Value: "ws"}, {Value: int64(0)}}
		updates := append([]driver.NamedValue{{Value: int64(8)}, {Value: false}}, args...)
		if _, e = read.(*statement).ExecContext(ctx, args); !errors.Is(e, errScope) {
			t.Fatal(e)
		}
		if _, e = write.(*statement).QueryContext(ctx, updates); !errors.Is(e, errScope) {
			t.Fatal(e)
		}
		if commit {
			e = tx.Commit()
		} else {
			e = tx.Rollback()
		}
		if !errors.Is(e, io.EOF) || c.IsValid() || c.ResetSession(ctx) != driver.ErrBadConn {
			t.Fatal(e)
		}
		if _, e = read.(*statement).QueryContext(ctx, args); !errors.Is(e, errScope) {
			t.Fatal(e)
		}
		if _, e = write.(*statement).ExecContext(ctx, updates); !errors.Is(e, errScope) {
			t.Fatal(e)
		}
		if f.queries+f.execs != 0 {
			t.Fatal("reached raw driver")
		}
	}
}

func TestInvalidEpochChange(t *testing.T) {
	s, f := fixture(t, "")
	for _, b := range []*pb.CoordinateAuthEpochRequest{nil, {}, {TenantId: "t", FsId: "ws", FsGeneration: 3, BumpMetaEpoch: true}, {TenantId: "t", FsId: "ws", FsGeneration: 3, BumpMetaEpoch: true, ChangeId: strings.Repeat("a", 256)}, {TenantId: "t", FsId: "ws", FsGeneration: 3, BumpMetaEpoch: true, BumpDataEpoch: true, ChangeId: "id"}} {
		if out, e := s.Bump(t.Context(), b); e == nil || out != nil || f.prepares != 0 {
			t.Fatal(out, e)
		}
	}
}

func TestAdmissionFailures(t *testing.T) {
	for _, name := range []string{"tenant", "fs", "subject", "op", "empty", "expired", "future", "hex", "short", "generation", "missing", "zero", "denied", "fault"} {
		t.Run(name, func(t *testing.T) {
			s, f := fixture(t, "session-"+name)
			a, e := s.WithPolicy(f)
			if e != nil {
				t.Fatal(e)
			}
			req := &pb.SessionStart{SessionId: strings.Repeat("a", 64), OpId: "op", Scope: &pb.WorkspaceScope{TenantId: "t", FsId: "ws", FsGeneration: 3, DataAuthEpoch: 1}, Principal: &pb.VerifiedPrincipal{SubjectType: "credential_lineage", SubjectId: "iam:x", Space: "space"}, Limits: &pb.SessionLimits{DeadlineUnixMs: time.Now().Add(time.Minute).UnixMilli()}}
			if e = a.Check(t.Context(), req, 0); !errors.Is(e, gateway.ErrDenied) || f.prepares != 0 {
				t.Fatal(e)
			}
			long := strings.Repeat("a", 256)
			want := gateway.ErrDenied
			switch name {
			case "tenant":
				req.Scope.TenantId = long
			case "fs":
				req.Scope.FsId = long
			case "subject":
				req.Principal.SubjectId = "iam:" + strings.Repeat(long, 8)
			case "op":
				req.OpId = long
			case "empty":
				req.OpId = ""
			case "expired":
				req.Limits.DeadlineUnixMs = 1
			case "future":
				req.Limits.DeadlineUnixMs = math.MaxInt64
			case "hex":
				req.SessionId = strings.Repeat("g", 64)
			case "short":
				req.SessionId = "aa"
			case "generation":
				req.Scope.FsGeneration++
			case "missing":
				want = sql.ErrNoRows
			case "zero":
				want = errState
			case "fault":
				want = io.EOF
			}
			if epoch, e := a.Admit(t.Context(), req); epoch != 0 || !errors.Is(e, want) {
				t.Fatal(epoch, e)
			}
			if name == "denied" || name == "fault" {
				if e := a.Check(t.Context(), req, 7); !errors.Is(e, want) || f.checks != 2 {
					t.Fatal(e, f)
				}
			} else if f.claims != 0 || f.checks != 0 {
				t.Fatal(f)
			}
		})
	}
}

func TestSessionGrant(t *testing.T) {
	s, f := fixture(t, "session")
	a, e := s.WithPolicy(f)
	if e != nil {
		t.Fatal(e)
	}
	p := &pb.VerifiedPrincipal{SubjectType: "workspace_owner", SubjectId: "drive9_owner:ws", Space: "space", ScopedRepoName: "demo", AllowedActions: []string{"read"}, ApiKeyId: "key", ApiKeyVersion: 1}
	req := &pb.SessionStart{SessionId: strings.Repeat("a", 64), OpId: "op", Scope: &pb.WorkspaceScope{TenantId: "t", FsId: "ws", FsGeneration: 3, DataAuthEpoch: 1}, Principal: p, Limits: &pb.SessionLimits{DeadlineUnixMs: time.Now().Add(time.Minute).UnixMilli()}}
	epoch, e := a.Admit(t.Context(), req)
	if e != nil {
		t.Fatal(e)
	}
	if e = a.Check(t.Context(), req, epoch); e != nil {
		t.Fatal(e)
	}
	for _, field := range []string{"repo", "space", "grant", "key", "version", "epoch", "readonly", "missing epoch", "missing space"} {
		copy := proto.Clone(req).(*pb.SessionStart)
		switch field {
		case "repo":
			copy.Principal.ScopedRepoName = ""
		case "space":
			copy.Principal.Space = "other"
		case "grant":
			copy.Principal.AllowedActions = append(copy.Principal.AllowedActions, "write")
		case "key":
			copy.Principal.ApiKeyId = "other"
		case "version":
			copy.Principal.ApiKeyVersion++
		case "epoch":
			copy.Scope.DataAuthEpoch++
		case "readonly":
			copy.Principal.WorkspaceReadOnly = true
		case "missing epoch":
			copy.Scope.DataAuthEpoch = 0
		case "missing space":
			copy.Principal.Space = ""
		}
		if e := a.Check(t.Context(), copy, epoch); !errors.Is(e, gateway.ErrDenied) || f.checks != 2 {
			t.Fatal(field, e, f.checks)
		}
	}
}
