package metadb

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

// The base policy checks membership and permitted actions.
// Only Authority exposes the decision after checking the binding on both sides.
type pushPolicy struct {
	Policy
	store *Store
}

func (s *Store) WithPushPolicy(base Policy) (*Authority, error) {
	if base == nil {
		return nil, errState
	}
	return s.WithPolicy(pushPolicy{base, s})
}
func (p pushPolicy) AuthorizeEnrollment(ctx context.Context, s *pb.SessionStart, r gateway.SmartRequest, epoch uint64) error {
	owner, ok := p.Policy.(OwnerPolicy)
	if !ok {
		return gateway.ErrDenied
	}
	return owner.AuthorizeEnrollment(ctx, s, r, epoch)
}

func (p pushPolicy) AuthorizeRefs(ctx context.Context, s *pb.SessionStart, epoch uint64, repo, source string, updates []receive.Update) (map[receive.Update]gateway.RefDecision, error) {
	sub, err := localSubject(s)
	if err != nil {
		return nil, err
	}
	route, err := gateway.ParseSmart(s)
	if err != nil || !route.Receive || route.Discovery || source != "proc_receive" || !frozenSubset(s.PushIntent, updates) {
		return nil, gateway.ErrDenied
	}
	id, err := strconv.ParseInt(repo, 10, 64)
	if err != nil || id < 1 || strconv.FormatInt(id, 10) != repo {
		return nil, errState
	}
	return p.store.authorizeUpdates(ctx, s, epoch, sub, route, id, updates)
}

func (store *Store) authorizeUpdates(ctx context.Context, s *pb.SessionStart, epoch uint64, sub gateway.Subject, route gateway.SmartRequest, id int64, updates []receive.Update) (map[receive.Update]gateway.RefDecision, error) {
	k := scope{sub.TenantID, sub.FSID}
	result := make(map[receive.Update]gateway.RefDecision, len(updates))
	err := store.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		v, e := readState(tx.QueryRowContext(ctx, lockGate, k.tenant, k.fs, shardFor(s.OpId)))
		if e != nil {
			return e
		}
		if v.deleted || v.generation != s.Scope.FsGeneration || uint64(v.epoch) != epoch {
			return gateway.ErrDenied
		}
		reader := policyRead{tx, k, id}
		who, facts, e := reader.loadActor(ctx, sub, route, v.generation)
		if e != nil {
			return e
		}
		sets, e := reader.loadSets(ctx, facts.defaultBranch)
		if e != nil {
			return e
		}
		for _, u := range updates {
			if e = ctx.Err(); e != nil {
				return e
			}
			decision, e := reader.evaluate(ctx, who, facts, sets, u)
			if e != nil {
				return e
			}
			result[u] = decision
		}
		return nil
	})
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errState
	}
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (p policyRead) loadActor(ctx context.Context, sub gateway.Subject, r gateway.SmartRequest, gen int64) (a actor, f pushFacts, err error) {
	var uid int64
	if err = p.row(ctx, mapping, sub.Type, sub.ID, gen).Scan(&uid); err != nil {
		return
	}
	if uid <= 0 {
		return a, f, errState
	}
	if a.login, err = p.actorLogin(ctx, uid); err != nil {
		return
	}
	var repo reservation
	if err = repo.load(ctx, p.tx, p.k, r, gen); err != nil {
		return
	}
	if repo.id != p.repo || !repo.ready {
		return a, f, errState
	}
	a, f, err = p.repositoryActor(ctx, uid, a.login, r.Repo)
	if err != nil {
		return a, f, err
	}
	// Publication follows a writable Drive9 bind. Local roles may add
	// branch-policy privileges but are not a second directory grant.
	switch sub.Type {
	case "workspace_owner":
		a.role = adminRole
	case "scoped_api_key", "credential_lineage":
		a.role = max(a.role, writeRole)
	default:
		return a, f, gateway.ErrDenied
	}
	f.role = a.role
	return a, f, nil
}

func (p policyRead) actorLogin(ctx context.Context, uid int64) (string, error) {
	var kind, login string
	err := p.row(ctx, userQuery, uid).Scan(&kind, &login)
	if errors.Is(err, sql.ErrNoRows) {
		return "", errState
	}
	if err != nil {
		return "", err
	}
	if kind != "User" || !validLogin(login) {
		return "", errState
	}
	return login, nil
}

func (p policyRead) repositoryActor(ctx context.Context, uid int64, actorLogin, repoName string) (a actor, f pushFacts, err error) {
	a.login = actorLogin
	f.ready = true
	var owner int64
	var name, full, kind, login string
	if err = p.row(ctx, repoQuery, p.repo).Scan(&owner, &name, &full, &f.defaultBranch, &f.archived, &f.disabled); err != nil {
		return
	}
	if owner <= 0 || name != repoName {
		return a, f, errState
	}
	if f.defaultBranch, err = defaultShort(f.defaultBranch); err != nil {
		return
	}
	if err = p.row(ctx, userQuery, owner).Scan(&kind, &login); err != nil {
		return
	}
	if !validLogin(login) || full != login+"/"+name {
		return a, f, errState
	}
	switch kind {
	case "User":
		if owner == uid {
			if login != a.login {
				return a, f, errState
			}
			a.role = adminRole
		}
	case "Organization":
		if owner == uid {
			return a, f, errState
		}
		if err = p.organization(ctx, &a, owner, uid); err != nil {
			return
		}
	default:
		return a, f, errState
	}
	err = p.permission(ctx, &a, collabQuery, uid)
	f.role = a.role
	return
}

func validLogin(login string) bool {
	return login != "" && strings.TrimSpace(login) == login && !strings.ContainsAny(login, "/\x00\r\n")
}

type ruleSpec struct {
	Kind       string              `json:"type"`
	Raw        json.RawMessage     `json:"parameters"`
	Parameters *statusRequirements `json:"-"`
}
type ruleSet struct {
	patterns
	rules []ruleSpec
}

func parseSet(target, enforcement, conditions, rules, def string) (ruleSet, error) {
	var s ruleSet
	if target != "branch" && target != "tag" {
		return s, errState
	}
	switch enforcement {
	case "evaluate", "disabled":
		return s, nil
	case "active":
	default:
		return s, errState
	}
	var err error
	s.patterns, err = parsePatterns(target, def, conditions)
	if err != nil || decodePolicy(rules, &s.rules) != nil {
		return s, errState
	}
	for i := range s.rules {
		r := &s.rules[i]
		switch r.Kind {
		case "creation", "update", "deletion", "non_fast_forward", "required_signatures":
			if r.Raw != nil {
				return s, errState
			}
		case "pull_request":
			// Opaque merge policy never grants a direct push.
			if len(r.Raw) > 0 && string(r.Raw) != "null" && r.Raw[0] != '{' {
				return s, errState
			}
		case "required_status_checks":
			r.Parameters = new(statusRequirements)
			if decodePolicy(string(r.Raw), r.Parameters) != nil {
				return s, errState
			}
			names, e := r.Parameters.contexts()
			if e != nil || len(names) == 0 && !r.Parameters.Strict {
				return s, errState
			}
		default:
			return s, errState
		}
	}
	return s, nil
}

func (p policyRead) loadSets(ctx context.Context, def string) ([]ruleSet, error) {
	rows, err := p.tx.QueryContext(ctx, rulesQuery, p.k.tenant, p.k.fs, p.repo)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var sets []ruleSet
	for rows.Next() {
		var target, enforcement, conditions, rules string
		if err = rows.Scan(&target, &enforcement, &conditions, &rules); err != nil {
			return nil, err
		}
		s, e := parseSet(target, enforcement, conditions, rules, def)
		if e != nil {
			return nil, e
		}
		if len(s.rules) > 0 {
			sets = append(sets, s)
		}
	}
	return sets, rows.Err()
}

func (p policyRead) passed(ctx context.Context, sha string, names map[string]bool) (bool, error) {
	for n := range names {
		ok, err := p.status(ctx, sha, n)
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

type protectionRow struct {
	guard                       branchGuard
	restriction, review, checks string
}

func (p policyRead) protectionRow(ctx context.Context, branch string) (protectionRow, error) {
	var row protectionRow
	b := &row.guard
	err := p.row(ctx, branchQuery, p.repo, branch).Scan(&b.enforceAdmins, &b.needsSignature, &b.allowForce, &b.allowDelete, &row.restriction, &row.review, &row.checks)
	return row, err
}

func (p policyRead) protection(ctx context.Context, a actor, u receive.Update) (*branchGuard, error) {
	row, err := p.protectionRow(ctx, strings.TrimPrefix(u.Ref, "refs/heads/"))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	b := row.guard
	names, err := b.parse(a, row.restriction, row.review, row.checks)
	if err != nil {
		return nil, err
	}
	if u.New != zeroOID && b.needsChecks && !b.strict && (a.role != adminRole || b.enforceAdmins) {
		b.checksPassed, err = p.passed(ctx, u.New, names)
	}
	// No trusted signature verifier is installed. Never assume verification.
	return &b, err
}
func (p policyRead) evaluate(ctx context.Context, a actor, f pushFacts, sets []ruleSet, u receive.Update) (gateway.RefDecision, error) {
	if strings.HasPrefix(u.Ref, "refs/heads/") {
		b, err := p.protection(ctx, a, u)
		if err != nil {
			return gateway.RejectRef, err
		}
		f.branch = b
	}
	for _, s := range sets {
		if !s.matches(u.Ref) {
			continue
		}
		for _, spec := range s.rules {
			r := pushRule{kind: spec.Kind}
			if r.kind == "required_status_checks" && u.New != zeroOID && !spec.Parameters.Strict {
				names, err := spec.Parameters.contexts()
				if err != nil {
					return gateway.RejectRef, err
				}
				r.satisfied, err = p.passed(ctx, u.New, names)
				if err != nil {
					return gateway.RejectRef, err
				}
			}
			f.rules = append(f.rules, r)
		}
	}
	return f.decide(u), nil
}
