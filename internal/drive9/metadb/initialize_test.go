package metadb

import (
	"database/sql/driver"
	"errors"
	"io"
	"testing"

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
		v := d.shards[i]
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
