package metadb

import (
	"context"
	"database/sql"
	"errors"

	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
)

const (
	lockUser           = "SELECT type,login FROM users WHERE tenant_id=? AND fs_id=? AND id=? FOR UPDATE"
	insertUser         = "INSERT INTO users (tenant_id,fs_id,id,type,login) VALUES (?,?,?,?,?)"
	lockBusinessRepo   = "SELECT owner_id,name,full_name,default_branch,archived,disabled FROM repositories WHERE tenant_id=? AND fs_id=? AND id=? FOR UPDATE"
	insertBusinessRepo = "INSERT INTO repositories (tenant_id,fs_id,id,owner_id,name,full_name,default_branch,archived,disabled) VALUES (?,?,?,?,?,?,?,?,?)"
)

func ownerLogin(ctx context.Context, tx *sql.Tx, k scope, id int64) (string, error) {
	var kind, login string
	if err := tx.QueryRowContext(ctx, lockUser, k.tenant, k.fs, id).Scan(&kind, &login); err != nil {
		return "", err
	}
	if kind != "User" || !validLogin(login) {
		return "", errState
	}
	return login, nil
}

func enrollUser(ctx context.Context, tx *sql.Tx, k scope, id int64, space string, fresh bool) error {
	if fresh {
		// A duplicate allocated ID must roll back, never adopt an unrelated login.
		return exactlyOne(tx.ExecContext(ctx, insertUser, k.tenant, k.fs, id, "User", "owner-"+space))
	}
	login, err := ownerLogin(ctx, tx, k, id)
	if errors.Is(err, sql.ErrNoRows) || err == nil && login != "owner-"+space {
		return errState
	}
	return err
}

// The reservation CAS and this business row commit together, including
// recovery after a lost creation reply. No branch override is sent by AGS.
func (d *discovery) registerRepository(ctx context.Context, tx *sql.Tx) error {
	k := d.k
	_, err := gateway.ForegroundSubject(d.start)
	if err != nil {
		return err
	}
	sub := workspaceOwner(k, d.route.Space)
	var user int64
	gen := d.start.Scope.FsGeneration
	if err = tx.QueryRowContext(ctx, mapping, k.tenant, k.fs, sub.Type, sub.ID, gen).Scan(&user); err != nil {
		return err
	}
	if err = verifyOwner(ctx, tx, k, d.route.Space, user, gen); err != nil {
		return err
	}
	login, err := ownerLogin(ctx, tx, k, user)
	if err != nil {
		return err
	}
	if login != "owner-"+d.route.Space {
		return errState
	}
	id, name := d.current.id, d.route.Repo
	full := login + "/" + name
	var owner int64
	var stored, fullName, branch string
	var archived, disabled bool
	err = tx.QueryRowContext(ctx, lockBusinessRepo, k.tenant, k.fs, id).Scan(&owner, &stored, &fullName, &branch, &archived, &disabled)
	if errors.Is(err, sql.ErrNoRows) {
		return exactlyOne(tx.ExecContext(ctx, insertBusinessRepo, k.tenant, k.fs, id, user, name, full, "refs/heads/"+d.current.branch, false, false))
	}
	if err != nil {
		return err
	}
	if owner != user || stored != name || fullName != full || branch != "refs/heads/"+d.current.branch || archived || disabled {
		return errState
	}
	return nil
}
