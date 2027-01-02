package metadb

import (
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

// Keep Maintain distinct from Write for existing tags.
type repoRole uint8

const (
	noRole repoRole = iota
	readRole
	triageRole
	writeRole
	maintainRole
	adminRole
)

const zeroOID = "0000000000000000000000000000000000000000"

// Facts for one validated tuple. The caller must resolve the current scoped
// actor, exact branch and all matching active rulesets before evaluation.
type pushFacts struct {
	role                      repoRole
	ready, archived, disabled bool
	defaultBranch             string
	branch                    *branchGuard
	rules                     []pushRule
}

type branchGuard struct {
	enforceAdmins, allowForce, allowDelete bool
	restricted, listed                     bool
	needsReview, reviewBypass              bool
	needsChecks, strict, checksPassed      bool
	needsSignature, signatureVerified      bool
}

func (b branchGuard) allows(role repoRole, deleting bool) bool {
	admin := role == adminRole && !b.enforceAdmins
	if !admin && b.restricted && !b.listed {
		return false
	}
	if deleting {
		return b.allowDelete
	}
	if b.needsSignature && !b.signatureVerified {
		return false
	}
	return admin || (!b.needsReview || b.reviewBypass) && !b.strict && (!b.needsChecks || b.checksPassed)
}

func defaultShort(raw string) (string, error) {
	short := strings.TrimPrefix(strings.TrimSpace(raw), "refs/heads/")
	if short == "" || plumbing.ReferenceName("refs/heads/"+short).Validate() != nil || strings.ContainsAny(short, "\x00\r\n") {
		return "", errState
	}
	return short, nil
}

// Active rulesets apply even to administrators.
type pushRule struct {
	kind      string
	satisfied bool
}

func (p pushFacts) decide(u receive.Update) gateway.RefDecision {
	creating, deleting := u.Old == zeroOID, u.New == zeroOID
	if !p.ready || p.archived || p.disabled || p.role < writeRole || p.role > adminRole || p.defaultBranch == "" || creating && deleting || !strings.HasPrefix(u.Ref, "refs/") {
		return gateway.RejectRef
	}
	ns, name, ok := strings.Cut(strings.TrimPrefix(u.Ref, "refs/"), "/")
	if !ok || ns == "" || name == "" {
		return gateway.RejectRef
	}
	force := !creating
	switch {
	case strings.HasPrefix(u.Ref, "refs/pull/"):
		return gateway.RejectRef
	case strings.HasPrefix(u.Ref, "refs/heads/"):
		if deleting && strings.TrimPrefix(u.Ref, "refs/heads/") == p.defaultBranch {
			return gateway.RejectRef
		}
		if b := p.branch; b != nil {
			if !b.allows(p.role, deleting) {
				return gateway.RejectRef
			}
			force = deleting || force && b.allowForce
		}
	case strings.HasPrefix(u.Ref, "refs/tags/"):
		force = force && p.role >= maintainRole
	default:
		force = deleting
	}
	for _, r := range p.rules {
		switch r.kind {
		case "creation":
			if creating {
				return gateway.RejectRef
			}
		case "update":
			if !creating && !deleting {
				return gateway.RejectRef
			}
		case "deletion":
			if deleting {
				return gateway.RejectRef
			}
		case "non_fast_forward":
			if !deleting {
				force = false
			}
		case "required_signatures", "required_status_checks":
			if !deleting && !r.satisfied {
				return gateway.RejectRef
			}
		default: // Includes pull_request. Direct pushes cannot use PR approvals.
			return gateway.RejectRef
		}
	}
	if force {
		return gateway.PermitForceOrDelete
	}
	return gateway.RequireFastForward
}
