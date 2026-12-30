package metadb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"testing"

	"github.com/go-sql-driver/mysql"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

// Single-workspace transaction image. A failed commit acknowledgement
// leaves committed rows visible to the next connection.
type initRows struct {
	shards      [16]state
	numbers     [3]int64
	wake        bool
	gen, init   int64
	receipt     state
	id          string
	intent      bool
	receiptInit int64
}

func kindIndex(kind any) int {
	switch kind {
	case "event":
		return 0
	case "repo":
		return 1
	case "user":
		return 2
	}
	panic("unknown kind")
}

func (f *fake) lookup(q string, a []driver.NamedValue) (driver.Rows, error) {
	d := &f.working
	var data []driver.Value
	var missing bool
	switch q {
	case lockGate:
		i := a[2].Value.(int64)
		if i != int64(f.locks) {
			f.t.Fatal("lock order", i)
		}
		f.locks++
		v := f.fixture.shards[i]
		data = []driver.Value{v.epoch, v.deleted, v.generation}
		missing = v.epoch == 0
	case lockSequence:
		next := d.numbers[kindIndex(a[2].Value)]
		data = []driver.Value{next}
		missing = next == 0
	case lockWake:
		data = []driver.Value{false}
		missing = !d.wake
	case lockMarker:
		data = []driver.Value{d.gen, d.init}
		missing = d.gen == 0
	case change, tombReceipt:
		data = []driver.Value{d.receipt.epoch, d.receipt.deleted, d.receipt.generation, d.intent}
		if q == tombReceipt {
			data = append(data, d.receiptInit)
		}
		missing = d.id != a[2].Value
	default:
		f.t.Fatal(q)
	}
	return &row{data: data, done: missing}, nil
}

func (f *fake) apply(q string, a []driver.NamedValue) (driver.Result, error) {
	d := &f.working
	if f.locks != 16 {
		f.t.Fatal("early write")
	}
	if f.fail == q {
		return nil, io.ErrUnexpectedEOF
	}
	num := func(i int) int64 { return a[i].Value.(int64) }
	switch q {
	case seedGate:
		if f.fixture.shards[num(2)].epoch != 0 {
			return nil, &mysql.MySQLError{Number: 1062}
		}
		d.shards[num(2)] = state{num(3), a[4].Value.(bool), num(5)}
	case advance:
		v := &d.shards[num(4)]
		v.epoch = num(0)
		v.deleted = a[1].Value.(bool)
	case seedSequence:
		d.numbers[kindIndex(a[2].Value)] = num(3)
	case seedMarker:
		d.gen, d.init = num(2), num(3)
	case moveMarker:
		d.init = num(0)
	case seedWake:
		d.wake = true
	case record:
		d.id = a[2].Value.(string)
		d.receipt = state{num(3), a[4].Value.(bool), num(5)}
		d.intent = a[6].Value.(bool)
		d.receiptInit = num(7)
	default:
		f.t.Fatal(q)
	}
	return driver.RowsAffected(1), nil
}

func initRequest(tomb bool) *pb.InitializeWorkspaceRequest {
	id := "init:3:1"
	if tomb {
		id = "tombstone:delete"
	}
	return &pb.InitializeWorkspaceRequest{TenantId: "t", FsId: "ws", FsGeneration: 3, InitGeneration: 1, ChangeId: id, TombstoneOnly: tomb}
}

func TestInitializationRecovery(t *testing.T) {
	s, f := fixture(t, "lost")
	d := &initRows{}
	f.fixture = d
	ctx := t.Context()
	r := initRequest(false)
	revoke := &pb.CoordinateAuthEpochRequest{TenantId: "t", FsId: "ws", FsGeneration: 3, ChangeId: "revoke", BumpMetaEpoch: true}
	if out, e := s.Bump(ctx, revoke); e == nil || out != nil || f.execs != 0 {
		t.Fatal(out, e)
	}
	if out, e := s.Initialize(ctx, r); !errors.Is(e, io.EOF) || out != nil || !d.wake || d.numbers != [3]int64{1, 1, 1} {
		t.Fatal(out, e, d)
	}
	f.fail = ""
	d.numbers[0] = 99
	check := func(r *pb.InitializeWorkspaceRequest, epoch uint64, deleted bool) {
		t.Helper()
		out, e := s.Initialize(ctx, r)
		if e != nil || out.GetMetaAuthEpoch() != epoch || out.GetFsDeleted() != deleted || out.GetInitGeneration() != r.InitGeneration || d.numbers[0] != 99 {
			t.Fatal(out, e, d)
		}
		for _, v := range d.shards {
			if v != (state{int64(epoch), deleted, 3}) {
				t.Fatal(v)
			}
		}
	}
	check(r, 1, false)
	if _, e := s.Bump(ctx, revoke); e != nil {
		t.Fatal(e)
	}
	check(r, 2, false)
	tomb := initRequest(true)
	check(tomb, 3, true)
	check(tomb, 3, true)
	check(r, 3, true)
	tomb.InitGeneration++
	if _, e := s.Initialize(ctx, tomb); !errors.Is(e, errState) || d.init != 1 {
		t.Fatal(e, d)
	}
	newer := initRequest(false)
	newer.InitGeneration = 2
	newer.ChangeId = "init:3:2"
	check(newer, 3, true)
	if _, e := s.Initialize(ctx, r); !errors.Is(e, errState) {
		t.Fatal(e)
	}
}

func TestDeleteBeforeInitialization(t *testing.T) {
	s, f := fixture(t, "")
	d := &initRows{}
	f.fixture = d
	for _, tomb := range []bool{true, true, false} {
		out, e := s.Initialize(t.Context(), initRequest(tomb))
		if e != nil || !out.GetFsDeleted() || out.GetMetaAuthEpoch() != 1 || d.wake || d.numbers != [3]int64{} || d.init != 1 {
			t.Fatal(out, e, d)
		}
	}
}

func TestInitializationRollback(t *testing.T) {
	for _, q := range []string{seedGate, seedSequence, seedMarker, seedWake, record} {
		s, f := fixture(t, q)
		f.fixture = &initRows{}
		if out, e := s.Initialize(t.Context(), initRequest(q == record)); !errors.Is(e, io.ErrUnexpectedEOF) || out != nil || *f.fixture != (initRows{}) || f.rollbacks != 1 {
			t.Fatal(q, out, e)
		}
	}
}

func TestInitializationCorruption(t *testing.T) {
	s, f := fixture(t, "")
	f.fixture = &initRows{}
	if _, e := s.Initialize(t.Context(), initRequest(false)); e != nil {
		t.Fatal(e)
	}
	original := *f.fixture
	for _, name := range []string{"shard", "all", "marker", "generation", "sequence", "wake", "epoch", "orphan"} {
		d := original
		switch name {
		case "shard":
			d.shards[7] = state{}
		case "all":
			d.shards = [16]state{}
		case "marker":
			d.gen = 0
		case "generation":
			d.gen++
		case "sequence":
			d.numbers[1] = 0
		case "wake":
			d.wake = false
		case "epoch":
			d.shards[15].epoch++
		case "orphan":
			d = initRows{wake: true}
		}
		for _, tomb := range []bool{false, true} {
			before := d
			f.fixture = &d
			if out, e := s.Initialize(t.Context(), initRequest(tomb)); !errors.Is(e, errState) || out != nil || d != before {
				t.Fatal(name, tomb, out, e)
			}
		}
	}
}

func TestInitializeAfterOrdinaryDeletion(t *testing.T) {
	s, f := fixture(t, "")
	f.fixture = &initRows{}
	ctx := t.Context()
	r := initRequest(false)
	b := &pb.CoordinateAuthEpochRequest{ChangeId: "delete", TenantId: "t", FsId: "ws", FsGeneration: 3, BumpMetaEpoch: true, MarkFsDeleted: true}
	if _, e := s.Bump(ctx, b); e == nil || f.execs != 0 {
		t.Fatal("ordinary delete seeded gates", e)
	}
	if _, e := s.Initialize(ctx, r); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Bump(ctx, b); e != nil {
		t.Fatal(e)
	}
	writes := f.execs
	if out, e := s.Initialize(ctx, r); e != nil || !out.GetFsDeleted() || out.GetMetaAuthEpoch() != 2 || writes != f.execs {
		t.Fatal(out, e)
	}
	for _, b.ChangeId = range []string{"init:3:1", "tombstone:delete"} {
		if _, e := s.Bump(ctx, b); e == nil || writes != f.execs {
			t.Fatal("reserved change", b.ChangeId, e)
		}
	}
}

func TestTombstoneLostAcknowledgement(t *testing.T) {
	s, f := fixture(t, "")
	f.fixture = &initRows{}
	ctx := t.Context()
	if _, e := s.Initialize(ctx, initRequest(false)); e != nil {
		t.Fatal(e)
	}
	f.fail = "lost"
	r := initRequest(true)
	if out, e := s.Initialize(ctx, r); out != nil || !errors.Is(e, io.EOF) {
		t.Fatal(out, e)
	}
	f.fail = ""
	writes := f.execs
	if out, e := s.Initialize(ctx, r); e != nil || out.GetMetaAuthEpoch() != 2 || !out.GetFsDeleted() || f.execs != writes {
		t.Fatal(out, e)
	}
}

func TestSupersededDeletionReceipt(t *testing.T) {
	s, f := fixture(t, "lost")
	f.fixture = &initRows{}
	r := initRequest(true)
	if out, e := s.Initialize(t.Context(), r); out != nil || !errors.Is(e, io.EOF) {
		t.Fatal(out, e)
	}
	f.fail = ""
	newer := initRequest(false)
	newer.ChangeId = "init:3:2"
	newer.InitGeneration = 2
	if out, e := s.Initialize(t.Context(), newer); e != nil || !out.GetFsDeleted() || out.GetInitGeneration() != 2 {
		t.Fatal(out, e)
	}
	writes := f.execs
	if out, e := s.Initialize(t.Context(), r); e != nil || !out.GetFsDeleted() || out.GetInitGeneration() != 2 || out.GetMetaAuthEpoch() != 1 || writes != f.execs {
		t.Fatal(out, e)
	}
	r.ChangeId = "tombstone:unknown"
	if out, e := s.Initialize(t.Context(), r); out != nil || !errors.Is(e, errState) || f.fixture.shards[0].epoch != 1 {
		t.Fatal(out, e)
	}
}

// The first transaction pauses after reading either one or all sixteen
// missing keys. The second connection commits before the first continues.
type pauseConnector struct {
	driver.Connector
	after      int
	commitPeer func() error
}
type pauseConn struct {
	*connection
	pause *pauseConnector
	reads int
}

func (p *pauseConnector) Connect(ctx context.Context) (driver.Conn, error) {
	c, e := p.Connector.Connect(ctx)
	if e != nil {
		return nil, e
	}
	return &pauseConn{connection: c.(*connection), pause: p}, nil
}
func (c *pauseConn) PrepareContext(ctx context.Context, q string) (driver.Stmt, error) {
	if c.reads == c.pause.after && (q == lockGate || q == seedGate) && c.pause.commitPeer != nil {
		run := c.pause.commitPeer
		c.pause.commitPeer = nil
		if e := run(); e != nil {
			return nil, e
		}
	}
	if q == lockGate {
		c.reads++
	}
	return c.connection.PrepareContext(ctx, q)
}

func TestFirstInitializationInterleaving(t *testing.T) {
	for _, after := range []int{1, 16} {
		for _, firstDelete := range []bool{true, false} {
			for _, peerDelete := range []bool{true, false} {
				d := &initRows{}
				peer, owner := fixture(t, "")
				owner.fixture = d
				req := initRequest(firstDelete)
				other := initRequest(peerDelete)
				actor := &fake{t: t, fixture: d}
				pause := &pauseConnector{Connector: connector{actor}, after: after, commitPeer: func() error {
					if _, e := peer.Initialize(t.Context(), other); e != nil {
						return e
					}
					if !peerDelete {
						d.numbers[1] = 23
					}
					return nil
				}}
				first := &Store{db: sql.OpenDB(pause)}
				t.Cleanup(func() { first.Close() })
				out, e := first.Initialize(t.Context(), req)
				if out != nil || actor.rollbacks != 1 || d.gen != 3 {
					t.Fatal(out, e, d)
				}
				if after == 1 {
					if !errors.Is(e, errState) {
						t.Fatal(e)
					}
				} else {
					var dup *mysql.MySQLError
					if !errors.As(e, &dup) || dup.Number != 1062 {
						t.Fatal(e)
					}
				}
				epoch := int64(1)
				if firstDelete && !peerDelete {
					epoch++
				}
				for _, r := range []*pb.InitializeWorkspaceRequest{req, other, req} {
					v, e := first.Initialize(t.Context(), r)
					if e != nil || v.GetMetaAuthEpoch() != uint64(epoch) || v.GetFsDeleted() != (firstDelete || peerDelete) {
						t.Fatal(v, e)
					}
					for _, gate := range d.shards {
						if gate != (state{epoch, firstDelete || peerDelete, 3}) {
							t.Fatal(gate)
						}
					}
					if !peerDelete && (!d.wake || d.numbers != [3]int64{1, 23, 1}) || peerDelete && (d.wake || d.numbers != [3]int64{}) {
						t.Fatal(d)
					}
				}
			}
		}
	}
}
