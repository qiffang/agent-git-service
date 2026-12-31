package metadb

import (
	"strings"
	"testing"

	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

func TestPushDecisions(t *testing.T) {
	const deny, ff, force = gateway.RejectRef, gateway.RequireFastForward, gateway.PermitForceOrDelete
	const head = "refs/heads/topic"
	old, next := strings.Repeat("1", 40), strings.Repeat("2", 40)
	check := func(p pushFacts, ref string, want ...gateway.RefDecision) {
		t.Helper()
		for i, u := range []receive.Update{{Ref: ref, Old: zeroOID, New: next}, {Ref: ref, Old: old, New: next}, {Ref: ref, Old: old, New: zeroOID}} {
			if got := p.decide(u); got != want[i] {
				t.Fatalf("%+v %v %d want %d", p, u, got, want[i])
			}
		}
	}
	p := pushFacts{ready: true, defaultBranch: "main", role: writeRole}
	for _, r := range []repoRole{noRole, readRole, triageRole, 99} {
		q := p
		q.role = r
		check(q, head, deny, deny, deny)
	}
	for _, q := range []pushFacts{{role: adminRole, defaultBranch: "main"}, {role: adminRole, ready: true}, {role: adminRole, ready: true, defaultBranch: "main", disabled: true}, {role: adminRole, ready: true, defaultBranch: "main", archived: true}} {
		check(q, head, deny, deny, deny)
	}
	check(p, head, ff, force, force)
	check(p, "refs/heads/main", ff, force, deny)
	check(p, "refs/tags/v1", ff, ff, ff)
	p.role = maintainRole
	check(p, "refs/tags/v1", ff, force, force)
	p.role = adminRole
	for _, ref := range []string{"refs/pull", "refs/pull/1/head", "refs/locks", "refs/custom"} {
		check(p, ref, deny, deny, deny)
	}
	check(p, "refs/locks/x", ff, ff, force)
	check(p, "refs/custom/x", ff, ff, force)
	b := &branchGuard{restricted: true, needsReview: true, strict: true}
	p.branch = b
	check(p, head, ff, ff, deny)
	b.needsSignature = true
	check(p, head, deny, deny, deny)
	b.allowDelete = true
	check(p, head, deny, deny, force)
	b.enforceAdmins = true
	check(p, head, deny, deny, deny)
	b.listed = true
	check(p, head, deny, deny, force)
	b.signatureVerified = true
	b.strict = false
	check(p, head, deny, deny, force)
	b.reviewBypass = true
	b.needsChecks = true
	check(p, head, deny, deny, force)
	b.checksPassed = true
	b.strict = true
	check(p, head, deny, deny, force)
	b.strict = false
	b.allowForce = true
	check(p, head, ff, force, force)
	check(p, "refs/heads/main", ff, force, deny)
	for _, tc := range []struct {
		kind                string
		create, update, del gateway.RefDecision
	}{
		{"creation", deny, ff, force}, {"update", ff, deny, force}, {"deletion", ff, ff, deny}, {"required_signatures", deny, deny, force}, {"required_status_checks", deny, deny, force}, {"pull_request", deny, deny, deny}, {"bad", deny, deny, deny},
	} {
		p.rules = []pushRule{{kind: "non_fast_forward"}, {kind: tc.kind}, {kind: "required_status_checks", satisfied: true}}
		check(p, head, tc.create, tc.update, tc.del)
	}
}
func TestDefaultShort(t *testing.T) {
	for _, v := range []string{"main", " refs/heads/main "} {
		if got, e := defaultShort(v); e != nil || got != "main" {
			t.Fatal(got, e)
		}
	}
	for _, v := range []string{"", "refs/heads/", "a..b", "topic.lock", "-a", "a b", "x//y"} {
		if _, e := defaultShort(v); e == nil {
			t.Fatal(v)
		}
	}
}
