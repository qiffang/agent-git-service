package metadb

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"math"
	"strings"

	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
)

const (
	lockPullNumber    = "SELECT next_pr_number FROM repositories WHERE tenant_id=? AND fs_id=? AND id=? FOR UPDATE"
	advancePullNumber = "UPDATE repositories SET next_pr_number=? WHERE tenant_id=? AND fs_id=? AND id=? AND next_pr_number=?"
	insertPull        = "INSERT INTO repository_pull_requests (tenant_id,fs_id,repo_id,number,state,pair_hash,merged,title,body,head_ref,base_ref,head_sha,base_sha,merge_commit_sha,author_id,pending_merge_op,pending_merge_sha,pending_head_sha,pending_base_sha,created_ms,updated_ms,merged_ms) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
	pullFields        = "SELECT number,state,merged,title,body,head_ref,base_ref,head_sha,base_sha,merge_commit_sha,pending_merge_op,pending_merge_sha,pending_head_sha,pending_base_sha FROM repository_pull_requests"
	pullScope         = " WHERE tenant_id=? AND fs_id=? AND repo_id=?"
	pullSelect        = pullFields + pullScope
	pairHint          = " USE INDEX (by_state_pair)"
	pullByNumber      = pullSelect + " AND number=?"
	pullByPair        = pullFields + pairHint + pullScope + " AND state=? AND pair_hash=? ORDER BY number ASC LIMIT 8"
	pullList          = pullSelect + " AND number<? ORDER BY number DESC LIMIT ?"
	pullByState       = pullSelect + " AND state=? AND number<? ORDER BY number DESC LIMIT ?"
	stageMerge        = "UPDATE repository_pull_requests SET pending_merge_op=?,pending_merge_sha=?,pending_head_sha=?,pending_base_sha=?,updated_ms=? WHERE tenant_id=? AND fs_id=? AND repo_id=? AND number=? AND state=? AND pending_merge_op=?"
	resolveMerge      = "UPDATE repository_pull_requests SET state=?,merged=?,head_sha=?,base_sha=?,merge_commit_sha=?,pending_merge_op=?,pending_merge_sha=?,pending_head_sha=?,pending_base_sha=?,updated_ms=?,merged_ms=? WHERE tenant_id=? AND fs_id=? AND repo_id=? AND number=? AND state=? AND pending_merge_op=? AND pending_merge_sha=? AND pending_head_sha=? AND pending_base_sha=?"
)

type pullRef struct {
	Ref string `json:"ref"`
	SHA string `json:"sha"`
}
type pull struct {
	Number                     int64   `json:"number"`
	State                      string  `json:"state"`
	Merged                     bool    `json:"merged"`
	Title                      string  `json:"title"`
	Body                       string  `json:"body"`
	Head                       pullRef `json:"head"`
	Base                       pullRef `json:"base"`
	MergeSHA                   string  `json:"merge_commit_sha"`
	pending, merge, head, base string
}

func commitID(s string) bool {
	return len(s) == 40 && s != zeroOID && strings.Trim(s, "0123456789abcdef") == ""
}

func readPull(row interface{ Scan(...any) error }) (pull, error) {
	var p pull
	err := row.Scan(&p.Number, &p.State, &p.Merged, &p.Title, &p.Body, &p.Head.Ref, &p.Base.Ref, &p.Head.SHA, &p.Base.SHA, &p.MergeSHA, &p.pending, &p.merge, &p.head, &p.base)
	if err != nil {
		return pull{}, err
	}
	if p.Number <= 0 || !gateway.ValidShortBranch(p.Head.Ref) || !gateway.ValidShortBranch(p.Base.Ref) || p.Head.Ref == p.Base.Ref || !commitID(p.Head.SHA) || !commitID(p.Base.SHA) ||
		p.State != "open" && p.State != "closed" || p.Merged && (p.State != "closed" || !commitID(p.MergeSHA)) || !p.Merged && p.MergeSHA != "" ||
		p.pending != "" && (p.State != "open" || !commitID(p.merge) || !commitID(p.head) || !commitID(p.base)) ||
		p.pending == "" && (p.merge != "" || p.head != "" || p.base != "") {
		return pull{}, errState
	}
	return p, nil
}

func (q policyRead) pulls(ctx context.Context, page pullPage) ([]pull, error) {
	args := []any{q.k.tenant, q.k.fs, q.repo}
	statement := pullList
	if page.state != "all" {
		statement = pullByState
		args = append(args, page.state)
	}
	rows, err := q.tx.QueryContext(ctx, statement, append(args, page.before, page.size)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list := make([]pull, 0, page.size)
	for rows.Next() {
		p, e := readPull(rows)
		if e != nil {
			return nil, e
		}
		if p.pending != "" {
			return nil, errState
		}
		list = append(list, p)
	}
	return list, rows.Err()
}

func pairHash(head, base string) []byte {
	sum := sha256.Sum256([]byte(head + "\x00" + base))
	return sum[:]
}
func (q policyRead) openPair(ctx context.Context, head, base string) (pull, error) {
	rows, err := q.tx.QueryContext(ctx, pullByPair, q.k.tenant, q.k.fs, q.repo, "open", pairHash(head, base))
	if err != nil {
		return pull{}, err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		count++
		p, e := readPull(rows)
		if e != nil {
			return pull{}, e
		}
		if p.Head.Ref == head && p.Base.Ref == base {
			return p, nil
		}
	}
	if err = rows.Err(); err != nil {
		return pull{}, err
	}
	if count == 8 {
		return pull{}, errState
	}
	return pull{}, sql.ErrNoRows
}

var errDuplicatePull = errors.New("pull request already open")

// Serialize the duplicate check and allocation on the repository row.
func (q policyRead) createPull(ctx context.Context, p pull, author, now int64) (pull, error) {
	var n int64
	if err := q.row(ctx, lockPullNumber, q.repo).Scan(&n); err != nil {
		return pull{}, err
	}
	if n < 1 || n == math.MaxInt64 || author <= 0 {
		return pull{}, errState
	}
	if old, err := q.openPair(ctx, p.Head.Ref, p.Base.Ref); err != sql.ErrNoRows {
		if err == nil {
			return old, errDuplicatePull
		}
		return pull{}, err
	}
	if err := exactlyOne(q.tx.ExecContext(ctx, advancePullNumber, n+1, q.k.tenant, q.k.fs, q.repo, n)); err != nil {
		return pull{}, err
	}
	p = pull{Number: n, State: "open", Head: p.Head, Base: p.Base, Title: p.Title, Body: p.Body}
	err := exactlyOne(q.tx.ExecContext(ctx, insertPull, q.k.tenant, q.k.fs, q.repo, n, "open", pairHash(p.Head.Ref, p.Base.Ref), false, p.Title, p.Body, p.Head.Ref, p.Base.Ref, p.Head.SHA, p.Base.SHA, "", author, "", "", "", "", now, now, 0))
	return p, err
}

func (q policyRead) stage(ctx context.Context, p pull, now int64) error {
	if p.pending == "" || !commitID(p.merge) || !commitID(p.head) || !commitID(p.base) {
		return errState
	}
	return exactlyOne(q.tx.ExecContext(ctx, stageMerge, p.pending, p.merge, p.head, p.base, now, q.k.tenant, q.k.fs, q.repo, p.Number, "open", ""))
}

func (q policyRead) resolve(ctx context.Context, p pull, committed bool, now int64) (pull, error) {
	if p.pending == "" || !commitID(p.merge) || !commitID(p.head) || !commitID(p.base) {
		return pull{}, errState
	}
	var mergedMS int64
	if committed {
		p.State, p.Merged, p.Head.SHA, p.Base.SHA, p.MergeSHA, mergedMS = "closed", true, p.head, p.base, p.merge, now
	}
	err := exactlyOne(q.tx.ExecContext(ctx, resolveMerge, p.State, p.Merged, p.Head.SHA, p.Base.SHA, p.MergeSHA, "", "", "", "", now, mergedMS, q.k.tenant, q.k.fs, q.repo, p.Number, "open", p.pending, p.merge, p.head, p.base))
	if err != nil {
		return pull{}, err
	}
	p.pending, p.merge, p.head, p.base = "", "", "", ""
	return p, nil
}
