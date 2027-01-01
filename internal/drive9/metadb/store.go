package metadb

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"hash/fnv"
	"math"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"google.golang.org/protobuf/proto"
)

var errState = errors.New("inconsistent Drive9 metadata")

type Store struct {
	db, scheduler *sql.DB
	wakeCh        chan struct{}
}

func scopedConnector(dsn string) (connector, error) {
	cfg, e := mysql.ParseDSN(dsn)
	if e != nil || cfg.DBName == "" || cfg.MultiStatements || cfg.InterpolateParams {
		return connector{}, errState
	}
	if cfg.Params == nil {
		cfg.Params = map[string]string{}
	}
	cfg.ParseTime = true
	cfg.Params["transaction_isolation"] = "'READ-COMMITTED'"
	cfg.Params["tidb_txn_mode"] = "'pessimistic'"
	base, e := mysql.NewConnector(cfg)
	if e != nil {
		return connector{}, e
	}
	return connector{base}, nil
}

func Open(dsn string) (*Store, error) {
	c, e := scopedConnector(dsn)
	if e != nil {
		return nil, e
	}
	db := sql.OpenDB(c)
	db.SetMaxOpenConns(64)
	db.SetMaxIdleConns(8)
	scheduler := sql.OpenDB(wakeConnector{c.base})
	scheduler.SetMaxOpenConns(2)
	scheduler.SetMaxIdleConns(1)
	return &Store{db: db, scheduler: scheduler, wakeCh: make(chan struct{}, 1)}, nil
}

func (s *Store) Close() error {
	if s.scheduler == nil {
		return s.db.Close()
	}
	return errors.Join(s.scheduler.Close(), s.db.Close())
}

func (s *Store) run(ctx context.Context, k scope, fn func(context.Context, *sql.Tx) error) error {
	if len(k.tenant) > 255 || len(k.fs) > 255 {
		return errScope
	}
	ctx = context.WithValue(ctx, scopeKey{}, k)
	tx, e := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if e != nil {
		return e
	}
	defer tx.Rollback()
	var level, mode string
	if e = tx.QueryRowContext(ctx, isolation).Scan(&level, &mode); e != nil {
		return e
	}
	if !strings.EqualFold(level, "READ-COMMITTED") || !strings.EqualFold(mode, "pessimistic") {
		return errState
	}
	if e = fn(ctx, tx); e != nil {
		return e
	}
	return tx.Commit()
}

type state struct {
	epoch      int64
	deleted    bool
	generation int64
}

func readState(row *sql.Row) (state, error) {
	var v state
	err := row.Scan(&v.epoch, &v.deleted, &v.generation)
	if err == nil && (v.epoch < 1 || v.generation < 1) {
		return state{}, errState
	}
	return v, err
}

func exactlyOne(result sql.Result, e error) error {
	if e != nil {
		return e
	}
	n, e := result.RowsAffected()
	if e != nil {
		return e
	}
	if n != 1 {
		return errState
	}
	return nil
}

// Bump serializes changes on the same pre-provisioned shards as admission.
// A lost commit acknowledgement is reconciled with the same change ID.
func (s *Store) Bump(ctx context.Context, b *pb.CoordinateAuthEpochRequest) (*pb.CoordinateAuthEpochResponse, error) {
	if b == nil || strings.HasPrefix(b.ChangeId, "init:") || strings.HasPrefix(b.ChangeId, "tombstone:") || b.TenantId == "" || b.FsId == "" || len(b.TenantId) > 255 || len(b.FsId) > 255 || !b.BumpMetaEpoch || b.BumpDataEpoch || b.FsGeneration < 1 || b.ChangeId == "" || len(b.ChangeId) > 255 {
		return nil, errState
	}
	k := scope{b.TenantId, b.FsId}
	var final state
	err := s.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		var current state
		for shard := 0; shard < 16; shard++ {
			v, e := readState(tx.QueryRowContext(ctx, lockGate, k.tenant, k.fs, shard))
			if e != nil {
				return e
			}
			if v.generation != b.FsGeneration || shard != 0 && current != v {
				return errState
			}
			current = v
		}
		var prior state
		var requested bool
		e := tx.QueryRowContext(ctx, change, k.tenant, k.fs, b.ChangeId).Scan(&prior.epoch, &prior.deleted, &prior.generation, &requested)
		if e == nil {
			if prior.generation != current.generation || prior.epoch > current.epoch || prior.epoch < 1 || requested != b.MarkFsDeleted || requested && !prior.deleted || prior.epoch == current.epoch && prior.deleted != current.deleted || prior.deleted && !current.deleted {
				return errState
			}
			final = prior
			return nil
		}
		if !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		if current.epoch == math.MaxInt64 {
			return errState
		}
		final = state{current.epoch + 1, current.deleted || b.MarkFsDeleted, current.generation}
		for shard := 0; shard < 16; shard++ {
			if e = exactlyOne(tx.ExecContext(ctx, advance, final.epoch, final.deleted, k.tenant, k.fs, shard)); e != nil {
				return e
			}
		}
		return exactlyOne(tx.ExecContext(ctx, record, k.tenant, k.fs, b.ChangeId, final.epoch, final.deleted, final.generation, b.MarkFsDeleted, 0))
	})
	if err != nil {
		return nil, err
	}
	return &pb.CoordinateAuthEpochResponse{MetaAuthEpoch: uint64(final.epoch), FsDeleted: final.deleted}, nil
}

func shardFor(op string) uint32 { h := fnv.New32a(); h.Write([]byte(op)); return h.Sum32() % 16 }

// Policy rechecks membership and actions against the pinned Drive9 grant.
// The caller holds no transaction or gate lock during this check.
type Policy interface {
	Authorize(context.Context, *pb.SessionStart, int64, uint64) error
}
type Authority struct {
	*Store
	policy Policy
}

var _ gateway.Authority = (*Authority)(nil)

func (s *Store) WithPolicy(p Policy) (*Authority, error) {
	if p == nil || s == nil || s.db == nil {
		return nil, errState
	}
	return &Authority{s, p}, nil
}

func (a *Authority) Admit(ctx context.Context, start *pb.SessionStart) (uint64, error) {
	return a.verify(ctx, start, 0, true)
}

func (a *Authority) Check(ctx context.Context, start *pb.SessionStart, epoch uint64) error {
	if epoch == 0 {
		return gateway.ErrDenied
	}
	_, e := a.verify(ctx, start, epoch, false)
	return e
}

func (a *Authority) verify(ctx context.Context, start *pb.SessionStart, expected uint64, admit bool) (uint64, error) {
	sub, e := localSubject(start)
	if e != nil {
		return 0, e
	}
	if len(sub.TenantID) > 255 || len(sub.FSID) > 255 || len(sub.ID) > 2048 || start.OpId == "" || len(start.OpId) > 120 || strings.HasPrefix(start.OpId, "create:") || len(start.SessionId) != 64 || start.Limits == nil {
		return 0, gateway.ErrDenied
	}
	if _, err := hex.DecodeString(start.SessionId); err != nil || start.Limits.DeadlineUnixMs <= time.Now().UnixMilli() || start.Limits.DeadlineUnixMs > time.Now().Add(15*time.Minute).UnixMilli() {
		return 0, gateway.ErrDenied
	}
	// Pin the server-issued grant, including the single-repo restriction and
	// credential version. A subject mapping alone cannot distinguish tickets.
	if start.Scope.DataAuthEpoch == 0 || start.Principal.Space == "" || len(start.Principal.Space) > 255 {
		return 0, gateway.ErrDenied
	}
	if gateway.RepoCreate(start) {
		if err := gateway.CheckRepoCreate(start); err != nil {
			return 0, err
		}
	}
	list := isList(start)
	if start.GetHttpRequest().GetMethod() == "GET" && start.HttpRequest.Path == "/api/v3/user/repos" && !list {
		_, err := gateway.RESTRead(start)
		return 0, err
	}
	grant, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&pb.SessionStart{Scope: start.Scope, Principal: start.Principal})
	if err != nil {
		return 0, gateway.ErrDenied
	}
	digest := sha256.Sum256(grant)
	id := strings.ToLower(start.SessionId)
	k := scope{sub.TenantID, sub.FSID}
	var epoch uint64
	var user int64
	var enrollmentEpoch uint64
	if admit {
		enrollmentEpoch, err = a.enrollment(ctx, k, start)
		if err != nil {
			return 0, err
		}
	}
	err = a.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		q := gate
		if admit {
			q = lockGate
		}
		v, e := readState(tx.QueryRowContext(ctx, q, k.tenant, k.fs, shardFor(start.OpId)))
		if e != nil {
			return e
		}
		epoch = uint64(v.epoch)
		if v.deleted || v.generation != start.Scope.FsGeneration || !admit && epoch != expected {
			return gateway.ErrDenied
		}
		var original int64
		if !admit {
			e = tx.QueryRowContext(ctx, pinned, k.tenant, k.fs, id, v.generation, start.OpId, v.epoch, sub.Type, sub.ID, start.Limits.DeadlineUnixMs, digest[:]).Scan(&original)
			if errors.Is(e, sql.ErrNoRows) || e == nil && (original < 0 || original == 0 && !list) {
				return gateway.ErrDenied
			}
			if e != nil {
				return e
			}
			if original == 0 {
				return (policyRead{tx: tx, k: k}).checkSpaceActor(ctx, start, 0)
			}
		}
		var newSubject, newOwner bool
		var owner int64
		empty := false
		if list && admit {
			_, e = (policyRead{tx: tx, k: k}).spaceOwner(ctx, start.Principal.Space, v.generation)
			empty = errors.Is(e, sql.ErrNoRows)
			if !empty && e != nil {
				return e
			}
		}
		if empty {
			if sub.Type == "workspace_owner" {
				e = tx.QueryRowContext(ctx, mapping, k.tenant, k.fs, sub.Type, sub.ID, v.generation).Scan(&user)
				if e == nil {
					return errState
				}
				if !errors.Is(e, sql.ErrNoRows) {
					return e
				}
			}
		} else if enrollmentEpoch != 0 {
			if epoch != enrollmentEpoch || start.Limits.DeadlineUnixMs <= time.Now().UnixMilli() {
				return gateway.ErrDenied
			}
			owner, newOwner, e = reserveOwner(ctx, tx, k, workspaceOwner(k, start.Principal.Space), start.Principal.Space, v.generation)
			if e != nil {
				return e
			}
			if e = enrollUser(ctx, tx, k, owner, start.Principal.Space, newOwner); e != nil {
				return e
			}
			user, newSubject = owner, newOwner
			if sub.Type != "workspace_owner" {
				user, newSubject, e = enrollKey(ctx, tx, k, sub, v.generation)
				if e != nil {
					return e
				}
				if user == owner {
					return errState
				}
			}
		} else {
			e = tx.QueryRowContext(ctx, mapping, k.tenant, k.fs, sub.Type, sub.ID, v.generation).Scan(&user)
			if errors.Is(e, sql.ErrNoRows) && admit && (sub.Type == "scoped_api_key" || sub.Type == "credential_lineage") {
				user, newSubject, e = enrollKey(ctx, tx, k, sub, v.generation)
			} else if errors.Is(e, sql.ErrNoRows) {
				if sub.Type == "workspace_owner" {
					return verifyOwner(ctx, tx, k, start.Principal.Space, 0, v.generation)
				}
				return gateway.ErrDenied
			}
			if e != nil {
				return e
			}
			if user <= 0 {
				return errState
			}
			if sub.Type == "workspace_owner" {
				if e := verifyOwner(ctx, tx, k, start.Principal.Space, user, v.generation); e != nil {
					return e
				}
			}
		}
		if !admit {
			if original != user {
				return gateway.ErrDenied
			}
			return nil
		}
		e = exactlyOne(tx.ExecContext(ctx, claim, k.tenant, k.fs, id, v.generation, start.OpId, start.Limits.DeadlineUnixMs, user, v.epoch, sub.Type, sub.ID, digest[:]))
		var dbErr *mysql.MySQLError
		if errors.As(e, &dbErr) && dbErr.Number == 1062 {
			return gateway.ErrDenied
		}
		if e == nil && newSubject {
			e = exactlyOne(tx.ExecContext(ctx, insertSubject, k.tenant, k.fs, sub.Type, sub.ID, user, v.generation))
		}
		if e == nil && newOwner && sub.Type != "workspace_owner" {
			o := workspaceOwner(k, start.Principal.Space)
			return exactlyOne(tx.ExecContext(ctx, insertSubject, k.tenant, k.fs, o.Type, o.ID, owner, v.generation))
		}
		return e
	})
	if err != nil {
		return 0, err
	}
	if e = a.policy.Authorize(ctx, start, user, epoch); e != nil {
		return 0, e
	}
	if admit {
		// Never hold admission locks while competing for expired rows.
		cleanup, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		_ = a.run(cleanup, k, func(ctx context.Context, tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, expireSessions, k.tenant, k.fs, time.Now().UnixMilli())
			return err
		})
	}
	return epoch, nil
}
