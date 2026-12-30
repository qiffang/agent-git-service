package adapter

import (
	"bytes"
	"testing"

	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
)

func TestLaunch(t *testing.T) {
	l := Launch{Ticket: filepipe.Ticket{1}, Frame: 256 << 10, IDBytes: 4096, UID: 1000, GID: 1000, Writable: 1}
	var buf bytes.Buffer
	if e := l.Write(&buf); e != nil {
		t.Fatal(e)
	}
	b := buf.Bytes()
	got, e := ReadLaunch(bytes.NewReader(b))
	if got != l || e != nil {
		t.Fatal("record mismatch")
	}
	o, e := got.Options()
	if e != nil || o.MaxWrite != int(l.Frame) || !o.NullPermissions || o.DisabledCapabilities&fuse.CAP_WRITEBACK_CACHE == 0 || *o.AttrTimeout != 0 || *o.EntryTimeout != 0 || *o.NegativeTimeout != 0 || o.AllowOther || o.UID != l.UID || o.GID != l.GID {
		t.Fatal("mount options")
	}
	for _, bad := range [][]byte{nil, b[:len(b)-1], append(bytes.Clone(b), 0), make([]byte, len(b))} {
		if _, e := ReadLaunch(bytes.NewReader(bad)); e == nil {
			t.Fatal("invalid record")
		}
	}
	for _, change := range []func(*Launch){
		func(v *Launch) { v.Frame = 4095 }, func(v *Launch) { v.Frame++ }, func(v *Launch) { v.UID = 0 }, func(v *Launch) { v.GID = 0 }, func(v *Launch) { v.Writable = 2 }, func(v *Launch) { v.IDBytes = 0 }, func(v *Launch) { v.Ticket = filepipe.Ticket{} },
	} {
		v := l
		change(&v)
		if v.Write(&buf) == nil {
			t.Fatal("invalid launch accepted")
		}
	}
}
