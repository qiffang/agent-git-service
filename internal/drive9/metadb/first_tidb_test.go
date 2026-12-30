//go:build drive9_tidb

package metadb

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

func TestTiDBFirstInitialization(t *testing.T) {
	dsn := os.Getenv("DRIVE9_AGS_ISOLATED_TEST_DSN")
	if dsn == "" {
		t.Skip("isolated TiDB fixture required")
	}
	for _, after := range []int{1, 16} {
		for _, pair := range []struct {
			name        string
			first, peer bool
		}{{"both live", false, false}, {"delete first", true, false}, {"delete peer", false, true}} {
			t.Run(pair.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				k := scope{"seed-" + uuid.NewString(), "ws"}
				req := initRequest(pair.first)
				req.TenantId = k.tenant
				other := initRequest(pair.peer)
				other.TenantId = k.tenant
				base, e := scopedConnector(dsn)
				if e != nil {
					t.Fatal(e)
				}
				peer, e := Open(dsn)
				if e != nil {
					t.Fatal(e)
				}
				defer peer.Close()
				setup, e := sql.Open("mysql", dsn)
				if e != nil {
					t.Fatal(e)
				}
				defer setup.Close()
				var committed bool
				pause := &pauseConnector{Connector: base, after: after, commitPeer: func() error {
					out, e := peer.Initialize(ctx, other)
					if e != nil {
						return e
					}
					if out.GetMetaAuthEpoch() != 1 || out.GetFsDeleted() != pair.peer {
						return errState
					}
					if !pair.peer {
						if e := exactlyOne(setup.ExecContext(ctx, "UPDATE id_sequences SET next_id=99 WHERE tenant_id=? AND fs_id=? AND kind='user'", k.tenant, k.fs)); e != nil {
							return e
						}
					}
					committed = true
					return nil
				}}
				first := &Store{db: sql.OpenDB(pause)}
				defer first.Close()
				out, e := first.Initialize(ctx, req)
				if !committed || out != nil || e == nil {
					t.Fatal("first attempt", after, committed, out, e)
				}
				if after == 1 {
					if !errors.Is(e, errState) {
						t.Fatal("mixed read", e)
					}
				} else {
					var dup *mysql.MySQLError
					if !errors.As(e, &dup) || dup.Number != 1062 {
						t.Fatal("insert collision", e)
					}
				}
				epoch := uint64(1)
				if pair.first {
					epoch++
				}
				deleted := pair.first || pair.peer
				for _, r := range []*pb.InitializeWorkspaceRequest{req, other, req} {
					v, e := first.Initialize(ctx, r)
					if e != nil || v.GetMetaAuthEpoch() != epoch || v.GetFsDeleted() != deleted || v.GetInitGeneration() != 1 {
						t.Fatal(v, e)
					}
				}
				for i := 0; i < 16; i++ {
					v, e := readState(setup.QueryRowContext(ctx, gate, k.tenant, k.fs, i))
					if e != nil || v != (state{int64(epoch), deleted, 3}) {
						t.Fatal(i, v, e)
					}
				}
				for _, kind := range []string{"event", "repo", "user"} {
					var next int64
					e := setup.QueryRowContext(ctx, "SELECT next_id FROM id_sequences WHERE tenant_id=? AND fs_id=? AND kind=?", k.tenant, k.fs, kind).Scan(&next)
					want := int64(1)
					if kind == "user" {
						want = 99
					}
					if pair.peer && !errors.Is(e, sql.ErrNoRows) || !pair.peer && (e != nil || next != want) {
						t.Fatal(kind, next, e)
					}
				}
				var pending bool
				e = setup.QueryRowContext(ctx, "SELECT has_pending FROM outbox_wakeup WHERE tenant_id=? AND fs_id=? AND bucket=?", k.tenant, k.fs, bucketFor(k)).Scan(&pending)
				if pair.peer && !errors.Is(e, sql.ErrNoRows) || !pair.peer && (e != nil || pending) {
					t.Fatal(pending, e)
				}
			})
		}
	}
}
