package metadb

import (
	"context"
	"database/sql/driver"
)

// This pool may see only workspace keys and their scheduling timestamp.
const (
	wakePrefix        = "SELECT tenant_id,fs_id,next_due FROM outbox_wakeup USE INDEX (due) WHERE bucket=? AND has_pending=TRUE AND "
	wakeOrder         = " ORDER BY next_due ASC,tenant_id ASC,fs_id ASC LIMIT 32"
	dueWakeSameTenant = wakePrefix + "next_due=? AND tenant_id=? AND fs_id>?" + wakeOrder
	dueWakeSameDue    = wakePrefix + "next_due=? AND tenant_id>?" + wakeOrder
	dueWakeAfterDue   = wakePrefix + "next_due>? AND next_due<=?" + wakeOrder
)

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
	if !ok || (q != dueWakeSameTenant && q != dueWakeSameDue && q != dueWakeAfterDue) {
		return nil, errScope
	}
	st, err := p.PrepareContext(ctx, q)
	if err != nil {
		return nil, err
	}
	return &wakeStmt{st, q}, nil
}

type wakeStmt struct {
	raw   driver.Stmt
	query string
}

func (s *wakeStmt) Close() error { return s.raw.Close() }
func (s *wakeStmt) NumInput() int {
	if s.query == dueWakeSameTenant {
		return 4
	}
	return 3
}
func (*wakeStmt) Exec([]driver.Value) (driver.Result, error) { return nil, errScope }
func (*wakeStmt) Query([]driver.Value) (driver.Rows, error)  { return nil, errScope }
func (s *wakeStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	q, ok := s.raw.(driver.StmtQueryContext)
	if !ok || len(args) != s.NumInput() {
		return nil, errScope
	}
	bucket, bok := args[0].Value.(int64)
	due, dok := args[1].Value.(int64)
	if !bok || bucket < 0 || bucket >= 64 || !dok {
		return nil, errScope
	}
	if s.query == dueWakeAfterDue {
		now, ok := args[2].Value.(int64)
		if !ok || now <= 0 || due < -1 {
			return nil, errScope
		}
	} else {
		if due < 0 {
			return nil, errScope
		}
		for _, a := range args[2:] {
			key, ok := a.Value.(string)
			if !ok || key == "" || len(key) > 255 {
				return nil, errScope
			}
		}
	}
	return q.QueryContext(ctx, args)
}
