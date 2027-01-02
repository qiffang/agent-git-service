// Package metadb scopes Drive9 metadata operations to one workspace.
package metadb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"

	"github.com/pingcap/tidb/parser"
	"github.com/pingcap/tidb/parser/ast"
	"github.com/pingcap/tidb/parser/opcode"
	_ "github.com/pingcap/tidb/parser/test_driver"
)

type scope struct{ tenant, fs string }
type scopeKey struct{}

var errScope = errors.New("metadata scope rejected")

// Only exact, reviewed single-table statements are admitted. All templates
// use the first two parameters for K. UPDATE offsets match their SET lists.
const (
	lookupRepo        = "SELECT repo_id,creation_op,ready,fs_generation,default_branch FROM ags_repo_reservations WHERE tenant_id=? AND fs_id=? AND space_id=? AND repo_name=?"
	insertRepo        = "INSERT INTO ags_repo_reservations (tenant_id,fs_id,space_id,repo_name,fs_generation,repo_id,creation_op,ready,default_branch) VALUES (?,?,?,?,?,?,?,?,?)"
	pendingRepo       = " WHERE tenant_id=? AND fs_id=? AND space_id=? AND repo_name=? AND fs_generation=? AND repo_id=? AND creation_op=? AND ready=?"
	finishRepo        = "UPDATE ags_repo_reservations SET ready=?" + pendingRepo
	retryRepo         = "UPDATE ags_repo_reservations SET creation_op=?,default_branch=?" + pendingRepo
	ownerSpace        = "SELECT user_id,enabled,fs_generation FROM ags_owner_spaces WHERE tenant_id=? AND fs_id=? AND space_id=?"
	lockOwner         = ownerSpace + " FOR UPDATE"
	insertOwner       = "INSERT INTO ags_owner_spaces (tenant_id,fs_id,space_id,fs_generation,user_id,enabled) VALUES (?,?,?,?,?,?)"
	insertSubject     = "INSERT INTO ags_subjects (tenant_id,fs_id,subject_type,subject_id,user_id,fs_generation) VALUES (?,?,?,?,?,?)"
	incrementSequence = "UPDATE id_sequences SET next_id=? WHERE tenant_id=? AND fs_id=? AND kind=? AND next_id=?"
	seedGate          = "INSERT INTO perm_gates (tenant_id,fs_id,shard,auth_epoch,fs_deleted,fs_generation) VALUES (?,?,?,?,?,?)"
	lockMarker        = "SELECT fs_generation,init_generation FROM ags_initializations WHERE tenant_id=? AND fs_id=? FOR UPDATE"
	seedMarker        = "INSERT INTO ags_initializations (tenant_id,fs_id,fs_generation,init_generation) VALUES (?,?,?,?)"
	moveMarker        = "UPDATE ags_initializations SET init_generation=? WHERE tenant_id=? AND fs_id=? AND fs_generation=?"
	lockSequence      = "SELECT next_id FROM id_sequences WHERE tenant_id=? AND fs_id=? AND kind=? FOR UPDATE"
	seedSequence      = "INSERT INTO id_sequences (tenant_id,fs_id,kind,next_id) VALUES (?,?,?,?)"
	lockWake          = "SELECT has_pending FROM outbox_wakeup WHERE tenant_id=? AND fs_id=? AND bucket=? FOR UPDATE"
	seedWake          = "INSERT INTO outbox_wakeup (tenant_id,fs_id,bucket,has_pending,next_due) VALUES (?,?,?,?,?)"
	tombReceipt       = "SELECT auth_epoch,fs_deleted,fs_generation,requested_delete,init_generation FROM ags_epoch_changes WHERE tenant_id=? AND fs_id=? AND change_id=?"
	isolation         = "SELECT @@session.transaction_isolation, @@session.tidb_txn_mode"
	gate              = "SELECT auth_epoch,fs_deleted,fs_generation FROM perm_gates WHERE tenant_id=? AND fs_id=? AND shard=?"
	lockGate          = gate + " FOR UPDATE"
	advance           = "UPDATE perm_gates SET auth_epoch=?,fs_deleted=? WHERE tenant_id=? AND fs_id=? AND shard=?"
	change            = "SELECT auth_epoch,fs_deleted,fs_generation,requested_delete FROM ags_epoch_changes WHERE tenant_id=? AND fs_id=? AND change_id=?"
	record            = "INSERT INTO ags_epoch_changes (tenant_id,fs_id,change_id,auth_epoch,fs_deleted,fs_generation,requested_delete,init_generation) VALUES (?,?,?,?,?,?,?,?)"
	expireSessions    = "DELETE FROM ags_sessions WHERE tenant_id=? AND fs_id=? AND expires_ms<? ORDER BY expires_ms,session_id LIMIT 32"
	claim             = "INSERT INTO ags_sessions (tenant_id,fs_id,session_id,fs_generation,op_id,expires_ms,user_id,auth_epoch,subject_type,subject_id,grant_digest) VALUES (?,?,?,?,?,?,?,?,?,?,?)"
	pinned            = "SELECT user_id FROM ags_sessions WHERE tenant_id=? AND fs_id=? AND session_id=? AND fs_generation=? AND op_id=? AND auth_epoch=? AND subject_type=? AND subject_id=? AND expires_ms=? AND grant_digest=?"
	mapping           = "SELECT user_id FROM ags_subjects WHERE tenant_id=? AND fs_id=? AND subject_type=? AND subject_id=? AND fs_generation=?"
)

func singleTable(refs *ast.TableRefsClause) bool {
	if refs == nil || refs.TableRefs == nil || refs.TableRefs.Right != nil || refs.TableRefs.On != nil {
		return false
	}
	src, ok := refs.TableRefs.Left.(*ast.TableSource)
	if !ok || src.AsName.O != "" {
		return false
	}
	t, ok := src.Source.(*ast.TableName)
	return ok && t.Schema.O == "" && t.AsOf == nil && len(t.PartitionNames) == 0 && len(t.IndexHints) == 0
}

func plain(c *ast.ColumnName) bool { return c != nil && c.Schema.O == "" && c.Table.O == "" }

func keys(e ast.ExprNode) ([]string, bool) {
	b, ok := e.(*ast.BinaryOperationExpr)
	if !ok {
		return nil, false
	}
	if b.Op == opcode.LogicAnd {
		l, ok := keys(b.L)
		if !ok {
			return nil, false
		}
		r, ok := keys(b.R)
		return append(l, r...), ok
	}
	col, ok := b.L.(*ast.ColumnNameExpr)
	_, param := b.R.(ast.ParamMarkerExpr)
	if b.Op != opcode.EQ || !ok || !param || !plain(col.Name) {
		return nil, false
	}
	return []string{col.Name.Name.O}, true
}

func updateOffset(q string) int {
	switch q {
	case resolveMerge:
		return 11
	case stageMerge:
		return 5
	case updatePolicyJob:
		return 4
	case replaceProtection:
		return 7
	case setDue, advance, retryRepo:
		return 2
	case advancePullNumber, advanceSession, moveMarker, incrementSequence, finishRepo:
		return 1
	}
	return 0
}

func audit(q string) error {
	if q == isolation {
		return nil
	}
	shape := q
	// Only the exact pair lookup may specify its ordered index.
	if q == pullByPair {
		shape = strings.Replace(q, pairHint, "", 1)
	}
	node, err := parser.New().ParseOneStmt(shape, "", "")
	if err != nil {
		return errScope
	}
	var names []string
	var ok bool
	switch n := node.(type) {
	case *ast.SelectStmt:
		if !singleTable(n.From) || n.With != nil || n.Having != nil || n.GroupBy != nil || (n.OrderBy != nil || n.Limit != nil) && q != statusQuery && q != runQuery && q != listRepos && q != firstDue && q != dueJobs && q != pullList && q != pullByState && q != pullByPair || n.SelectIntoOpt != nil || len(n.WindowSpecs) != 0 || n.Fields == nil {
			return errScope
		}
		for _, f := range n.Fields.Fields {
			c, ok := f.Expr.(*ast.ColumnNameExpr)
			if !ok || !plain(c.Name) || f.AsName.O != "" {
				return errScope
			}
		}
		where := n.Where
		if q == listRepos || q == dueJobs || q == pullList || q == pullByState {
			// Only these fixed templates may end in a range.
			and, valid := where.(*ast.BinaryOperationExpr)
			if !valid || and.Op != opcode.LogicAnd {
				return errScope
			}
			where = and.L
		}
		names, ok = keys(where)
	case *ast.DeleteStmt:
		if (q != deleteProtection && q != expireSessions) || !singleTable(n.TableRefs) {
			return errScope
		}
		where := n.Where
		if q == expireSessions {
			and, valid := where.(*ast.BinaryOperationExpr)
			if !valid || and.Op != opcode.LogicAnd {
				return errScope
			}
			where = and.L
		}
		names, ok = keys(where)
	case *ast.UpdateStmt:
		if !singleTable(n.TableRefs) || n.MultipleTable || n.With != nil || n.Order != nil || n.Limit != nil || len(n.List) != updateOffset(q) {
			return errScope
		}
		for _, a := range n.List {
			if !plain(a.Column) || a.Column.Name.L == "tenant_id" || a.Column.Name.L == "fs_id" {
				return errScope
			}
			if _, param := a.Expr.(ast.ParamMarkerExpr); !param {
				return errScope
			}
		}
		names, ok = keys(n.Where)
	case *ast.InsertStmt:
		if !singleTable(n.Table) || n.IsReplace || n.IgnoreErr && q != ensureWake || n.Select != nil || len(n.Lists) != 1 || len(n.OnDuplicate) != 0 || len(n.Lists[0]) != len(n.Columns) {
			return errScope
		}
		seen := map[string]bool{}
		for j, c := range n.Columns {
			if !plain(c) || seen[c.Name.L] {
				return errScope
			}
			seen[c.Name.L] = true
			if _, param := n.Lists[0][j].(ast.ParamMarkerExpr); !param {
				return errScope
			}
			names = append(names, c.Name.O)
		}
		ok = true
	}
	if !ok || len(names) < 2 || names[0] != "tenant_id" || names[1] != "fs_id" {
		return errScope
	}
	return nil
}

type connector struct{ base driver.Connector }

func (c connector) Driver() driver.Driver { return blockedDriver{} }

type blockedDriver struct{}

func (blockedDriver) Open(string) (driver.Conn, error) { return nil, errScope }

func (c connector) Connect(ctx context.Context) (driver.Conn, error) {
	raw, e := c.base.Connect(ctx)
	if e != nil {
		return nil, e
	}
	return &connection{raw: raw}, nil
}

type connection struct {
	raw    driver.Conn
	active *transaction
	broken bool
}

func (c *connection) Close() error { return c.raw.Close() }

func (c *connection) Begin() (driver.Tx, error) { return nil, errScope }

func (c *connection) Prepare(string) (driver.Stmt, error) { return nil, errScope }

func (c *connection) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	k, ok := ctx.Value(scopeKey{}).(scope)
	b, supported := c.raw.(driver.ConnBeginTx)
	if !ok || !supported || k.tenant == "" || k.fs == "" || c.active != nil || opts.Isolation != driver.IsolationLevel(sql.LevelReadCommitted) {
		return nil, errScope
	}
	tx, e := b.BeginTx(ctx, opts)
	if e != nil {
		return nil, e
	}
	c.active = &transaction{conn: c, raw: tx, k: k}
	return c.active, nil
}

type transaction struct {
	conn *connection
	raw  driver.Tx
	k    scope
}

func (t *transaction) finish(e error) error {
	t.conn.active = nil
	t.conn.broken = e != nil
	return e
}

func (t *transaction) Commit() error { return t.finish(t.raw.Commit()) }

func (t *transaction) Rollback() error { return t.finish(t.raw.Rollback()) }

func (c *connection) IsValid() bool {
	if c.broken || c.active != nil {
		return false
	}
	v, ok := c.raw.(driver.Validator)
	return !ok || v.IsValid()
}

func (c *connection) ResetSession(ctx context.Context) error {
	if !c.IsValid() {
		return driver.ErrBadConn
	}
	if r, ok := c.raw.(driver.SessionResetter); ok {
		return r.ResetSession(ctx)
	}
	return nil
}

func (c *connection) PrepareContext(ctx context.Context, q string) (driver.Stmt, error) {
	k, ok := ctx.Value(scopeKey{}).(scope)
	p, supported := c.raw.(driver.ConnPrepareContext)
	if !ok || !supported || c.active == nil || c.active.k != k {
		return nil, errScope
	}
	switch q {
	case lockPullNumber, advancePullNumber, insertPull, pullByNumber, pullByPair, pullList, pullByState, stageMerge, resolveMerge, dueJobs, lockPolicyJob, updatePolicyJob, firstDue, ensureWake, lockChange, putPending, advanceSession, lockProtection, putProtection, replaceProtection, deleteProtection, lockDue, setDue, listRepos, scopedRepo, userQuery, repoQuery, collabQuery, orgQuery, membersQuery, teamQuery, grantQuery, branchQuery, rulesQuery, statusQuery, runQuery, lockUser, insertUser, lockBusinessRepo, insertBusinessRepo, lookupRepo, insertRepo, finishRepo, retryRepo, ownerSpace, lockOwner, insertOwner, insertSubject, incrementSequence, seedGate, lockMarker, seedMarker, moveMarker, lockSequence, seedSequence, lockWake, seedWake, tombReceipt, isolation, gate, lockGate, advance, change, record, expireSessions, claim, pinned, mapping:
	default:
		return nil, errScope
	}
	if err := audit(q); err != nil {
		return nil, err
	}
	st, e := p.PrepareContext(ctx, q)
	if e != nil {
		return nil, e
	}
	return &statement{st, c.active, q}, nil
}

type statement struct {
	raw driver.Stmt
	tx  *transaction
	q   string
}

func (s *statement) Close() error { return s.raw.Close() }

func (s *statement) NumInput() int { return strings.Count(s.q, "?") }

func (s *statement) Exec([]driver.Value) (driver.Result, error) { return nil, errScope }

func (s *statement) Query([]driver.Value) (driver.Rows, error) { return nil, errScope }

func (s *statement) valid(ctx context.Context, args []driver.NamedValue, write bool) bool {
	k, ok := ctx.Value(scopeKey{}).(scope)
	if !ok || s.tx.conn.active != s.tx || s.tx.k != k || len(args) != s.NumInput() || write != (updateOffset(s.q) > 0 || s.q == insertPull || s.q == ensureWake || s.q == putPending || s.q == putProtection || s.q == deleteProtection || s.q == insertBusinessRepo || s.q == insertUser || s.q == insertRepo || s.q == insertOwner || s.q == insertSubject || s.q == seedMarker || s.q == seedSequence || s.q == seedWake || s.q == seedGate || s.q == record || s.q == claim || s.q == expireSessions) {
		return false
	}
	if s.q == isolation {
		return true
	}
	if s.q == pullList || s.q == pullByState {
		size, ok := args[len(args)-1].Value.(int64)
		if !ok || size < 1 || size > 100 {
			return false
		}
	}
	if s.q == listRepos {
		size, ok := args[5].Value.(int64)
		if !ok || size < 1 || size > 100 || args[3].Value != false {
			return false
		}
	}
	i := updateOffset(s.q)
	return args[i].Value == k.tenant && args[i+1].Value == k.fs
}

func (s *statement) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	st, ok := s.raw.(driver.StmtExecContext)
	if !ok || !s.valid(ctx, args, true) {
		return nil, errScope
	}
	return st.ExecContext(ctx, args)
}

func (s *statement) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	st, ok := s.raw.(driver.StmtQueryContext)
	if !ok || !s.valid(ctx, args, false) {
		return nil, errScope
	}
	return st.QueryContext(ctx, args)
}
