package metadb

import (
	"context"
	"database/sql"
	"errors"
)

// The caller supplies the live head, not the synthetic merge commit.
// Ancestry is checked on the bound stream before entering the transaction.
func (p policyRead) mergeAllowed(ctx context.Context, a actor, f pushFacts, branch, head string, upToDate bool) (bool, error) {
	if !f.ready || f.archived || f.disabled || a.role < writeRole || a.role > adminRole {
		return false, nil
	}
	row, err := p.protectionRow(ctx, branch)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	sets, err := p.loadSets(ctx, f.defaultBranch)
	if err != nil {
		return false, err
	}
	names, ok, err := mergeRequirements(a, row, sets, branch, upToDate)
	if err != nil || !ok {
		return false, err
	}
	return p.passed(ctx, head, names)
}

func mergeRequirements(a actor, row protectionRow, sets []ruleSet, branch string, upToDate bool) (map[string]bool, bool, error) {
	names := map[string]bool{}
	b := row.guard
	checks, err := b.parse(a, row.restriction, row.review, row.checks)
	if err != nil {
		return nil, false, err
	}
	if b.needsSignature {
		return nil, false, nil
	}
	if a.role != adminRole || b.enforceAdmins {
		if b.restricted && !b.listed || b.strict && !upToDate {
			return nil, false, nil
		}
		if b.needsReview && !b.reviewBypass {
			var r reviews
			if decodePolicy(row.review, &r) != nil || r.Count > 0 || r.CodeOwners {
				return nil, false, nil
			}
		}
		for name := range checks {
			names[name] = true
		}
	}
	for _, set := range sets {
		if !set.matches("refs/heads/" + branch) {
			continue
		}
		for _, rule := range set.rules {
			switch rule.Kind {
			case "creation", "deletion", "non_fast_forward":
			case "pull_request":
				if !mergeReviewAllowed(rule.Raw) {
					return nil, false, nil
				}
			case "required_status_checks":
				if rule.Parameters == nil || rule.Parameters.Strict && !upToDate {
					return nil, false, nil
				}
				checks, err := rule.Parameters.contexts()
				if err != nil {
					return nil, false, nil
				}
				for name := range checks {
					names[name] = true
				}
			default:
				return nil, false, nil
			}
		}
	}
	return names, true, nil
}

func mergeReviewAllowed(raw []byte) bool {
	if len(raw) == 0 || string(raw) == "null" {
		return true
	}
	var r struct {
		Count   int  `json:"required_approving_review_count"`
		Dismiss bool `json:"dismiss_stale_reviews_on_push"`
		Owners  bool `json:"require_code_owner_review"`
		Last    bool `json:"require_last_push_approval"`
		Threads bool `json:"required_review_thread_resolution"`
	}
	return decodePolicy(string(raw), &r) == nil && r.Count == 0 && !r.Owners && !r.Last
}
