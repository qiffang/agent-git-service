package metadb

import (
	"context"
	"database/sql"
	"errors"
	"hash/fnv"
	"math"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
)

func bucketFor(k scope) uint32 {
	h := fnv.New32a()
	h.Write([]byte(k.tenant + "\x00" + k.fs))
	return h.Sum32() % 64
}

// No gap locks are assumed. Concurrent creators contend on the same primary
// keys. Any conflict rolls the transaction back and the coordinator retries.
func lockShards(ctx context.Context, tx *sql.Tx, k scope, gen int64) (state, error) {
	var current state
	count := 0
	for i := 0; i < 16; i++ {
		v, e := readState(tx.QueryRowContext(ctx, lockGate, k.tenant, k.fs, i))
		if errors.Is(e, sql.ErrNoRows) {
			continue
		}
		if e != nil {
			return state{}, e
		}
		if v.generation != gen || count > 0 && v != current {
			return state{}, errState
		}
		current = v
		count++
	}
	if count != 0 && count != 16 {
		return state{}, errState
	}
	return current, nil
}

func checkSequences(ctx context.Context, tx *sql.Tx, k scope, fresh, create bool) error {
	// Kinds are locked in byte order. Migrate every K before adding a kind.
	for _, kind := range []string{"event", "repo", "user"} {
		var next int64
		e := tx.QueryRowContext(ctx, lockSequence, k.tenant, k.fs, kind).Scan(&next)
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		if fresh != (e != nil) || e == nil && next < 1 {
			return errState
		}
		if create {
			if e = exactlyOne(tx.ExecContext(ctx, seedSequence, k.tenant, k.fs, kind, 1)); e != nil {
				return e
			}
		}
	}
	return nil
}

func checkWake(ctx context.Context, tx *sql.Tx, k scope, fresh, create bool) error {
	var pending bool
	bucket := bucketFor(k)
	e := tx.QueryRowContext(ctx, lockWake, k.tenant, k.fs, bucket).Scan(&pending)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return e
	}
	if fresh != (e != nil) {
		return errState
	}
	if create {
		return exactlyOne(tx.ExecContext(ctx, seedWake, k.tenant, k.fs, bucket, false, 0))
	}
	return nil
}

func markInitialization(ctx context.Context, tx *sql.Tx, k scope, r *pb.InitializeWorkspaceRequest, fresh, replay bool) (int64, error) {
	var gen, init int64
	e := tx.QueryRowContext(ctx, lockMarker, k.tenant, k.fs).Scan(&gen, &init)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return 0, e
	}
	if fresh != (e != nil) {
		return 0, errState
	}
	if fresh {
		return r.InitGeneration, exactlyOne(tx.ExecContext(ctx, seedMarker, k.tenant, k.fs, r.FsGeneration, r.InitGeneration))
	}
	if gen != r.FsGeneration || init < 1 || init > r.InitGeneration && !replay {
		return 0, errState
	}
	if init < r.InitGeneration {
		return r.InitGeneration, exactlyOne(tx.ExecContext(ctx, moveMarker, r.InitGeneration, k.tenant, k.fs, gen))
	}
	return init, nil
}

func tombstone(ctx context.Context, tx *sql.Tx, k scope, r *pb.InitializeWorkspaceRequest, v state, fresh bool) (state, bool, error) {
	var prior state
	var requested bool
	var init int64
	e := tx.QueryRowContext(ctx, tombReceipt, k.tenant, k.fs, r.ChangeId).Scan(&prior.epoch, &prior.deleted, &prior.generation, &requested, &init)
	if e == nil {
		if fresh || !requested || !v.deleted || !prior.deleted || prior.epoch < 1 || prior.epoch > v.epoch || prior.generation != v.generation || init != r.InitGeneration {
			return state{}, false, errState
		}
		return v, true, nil
	}
	if !errors.Is(e, sql.ErrNoRows) {
		return state{}, false, e
	}
	if !fresh {
		if v.epoch == math.MaxInt64 {
			return state{}, false, errState
		}
		v.epoch++
		v.deleted = true
		for i := 0; i < 16; i++ {
			if e := exactlyOne(tx.ExecContext(ctx, advance, v.epoch, true, k.tenant, k.fs, i)); e != nil {
				return state{}, false, e
			}
		}
	}
	return v, false, exactlyOne(tx.ExecContext(ctx, record, k.tenant, k.fs, r.ChangeId, v.epoch, true, v.generation, true, r.InitGeneration))
}

// Initialize seeds all rows atomically. A retry reads the current epoch and
// deletion state, never a pre-deletion snapshot. It does not activate the FS.
func (s *Store) Initialize(ctx context.Context, r *pb.InitializeWorkspaceRequest) (*pb.InitializeWorkspaceResponse, error) {
	if !gateway.ValidInitialization(r) {
		return nil, errState
	}
	k := scope{r.TenantId, r.FsId}
	var final state
	var generation int64
	err := s.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		v, e := lockShards(ctx, tx, k, r.FsGeneration)
		if e != nil {
			return e
		}
		fresh := v.epoch == 0
		if fresh {
			v = state{1, r.TombstoneOnly, r.FsGeneration}
			for i := 0; i < 16; i++ {
				if e := exactlyOne(tx.ExecContext(ctx, seedGate, k.tenant, k.fs, i, v.epoch, v.deleted, v.generation)); e != nil {
					return e
				}
			}
		}
		aux := fresh || !v.deleted
		create := fresh && !v.deleted
		if aux {
			if e := checkSequences(ctx, tx, k, fresh, create); e != nil {
				return e
			}
		}
		var replay bool
		if r.TombstoneOnly {
			v, replay, e = tombstone(ctx, tx, k, r, v, fresh)
			if e != nil {
				return e
			}
		}
		generation, e = markInitialization(ctx, tx, k, r, fresh, replay)
		if e != nil {
			return e
		}
		if aux {
			if e := checkWake(ctx, tx, k, fresh, create); e != nil {
				return e
			}
		}
		final = v
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &pb.InitializeWorkspaceResponse{MetaAuthEpoch: uint64(final.epoch), FsDeleted: final.deleted, InitGeneration: generation}, nil
}
