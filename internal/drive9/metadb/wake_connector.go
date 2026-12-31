package metadb

import (
	"context"
	"database/sql/driver"
)

// This pool may see workspace keys only. It cannot run tenant queries.
const dueWake = "SELECT tenant_id,fs_id FROM outbox_wakeup USE INDEX (due) WHERE bucket=? AND has_pending=TRUE AND next_due<=? ORDER BY next_due ASC,tenant_id ASC,fs_id ASC LIMIT 32"

type wakeConnector struct{ base driver.Connector }

func (wakeConnector) Driver() driver.Driver { return blockedDriver{} }
func (c wakeConnector) Connect(ctx context.Context) (driver.Conn, error) {
	raw, err := c.base.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &wakeConn{raw}, nil
}

type wakeConn struct{ raw driver.Conn }

func (c *wakeConn) Close() error                      { return c.raw.Close() }
func (*wakeConn) Begin() (driver.Tx, error)           { return nil, errScope }
func (*wakeConn) Prepare(string) (driver.Stmt, error) { return nil, errScope }
func (c *wakeConn) PrepareContext(ctx context.Context, q string) (driver.Stmt, error) {
	p, ok := c.raw.(driver.ConnPrepareContext)
	if q != dueWake || !ok {
		return nil, errScope
	}
	st, err := p.PrepareContext(ctx, q)
	if err != nil {
		return nil, err
	}
	return &wakeStmt{st}, nil
}

type wakeStmt struct{ raw driver.Stmt }

func (s *wakeStmt) Close() error                             { return s.raw.Close() }
func (*wakeStmt) NumInput() int                              { return 2 }
func (*wakeStmt) Exec([]driver.Value) (driver.Result, error) { return nil, errScope }
func (*wakeStmt) Query([]driver.Value) (driver.Rows, error)  { return nil, errScope }
func (s *wakeStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	q, ok := s.raw.(driver.StmtQueryContext)
	if !ok || len(args) != 2 {
		return nil, errScope
	}
	bucket, bok := args[0].Value.(int64)
	now, nok := args[1].Value.(int64)
	if !bok || bucket < 0 || bucket >= 64 || !nok || now <= 0 {
		return nil, errScope
	}
	return q.QueryContext(ctx, args)
}
