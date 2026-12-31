package metadb

import "testing"

func TestMergeRequirements(t *testing.T) {
	user := actor{login: "alice", role: writeRole}
	admin := actor{login: "alice", role: adminRole}
	for _, tc := range []struct {
		row         protectionRow
		who         actor
		fresh, want bool
	}{
		{protectionRow{review: `{"required_approving_review_count":0}`}, user, false, true},
		{protectionRow{review: `{"required_approving_review_count":1}`}, user, true, false},
		{protectionRow{review: `{"require_code_owner_reviews":true}`}, user, true, false},
		{protectionRow{review: `{"require_code_owner_reviews":true,"bypass_pull_request_allowances":{"users":["alice"]}}`}, user, true, true},
		{protectionRow{restriction: `{"users":["bob"]}`}, user, true, false},
		{protectionRow{guard: branchGuard{needsSignature: true}}, admin, true, false},
		{protectionRow{guard: branchGuard{needsSignature: true, enforceAdmins: true}}, admin, true, false},
		{protectionRow{checks: `{"strict":true,"contexts":["ci"]}`}, user, false, false},
	} {
		if _, ok, e := mergeRequirements(tc.who, tc.row, nil, "main", tc.fresh); e != nil || ok != tc.want {
			t.Fatal(tc)
		}
	}
	for _, tc := range []struct {
		rules       string
		fresh, want bool
	}{
		{`[{"type":"update"}]`, true, false},
		{`[{"type":"required_signatures"}]`, true, false},
		{`[{"type":"creation"},{"type":"deletion"},{"type":"non_fast_forward"}]`, true, true},
		{`[{"type":"pull_request","parameters":{"require_last_push_approval":true}}]`, true, false},
		{`[{"type":"pull_request","parameters":{"unknown":false}}]`, true, false},
		{`[{"type":"pull_request","parameters":{"required_approving_review_count":-1}}]`, true, false},
		{`[{"type":"pull_request","parameters":null}]`, true, true},
		{`[{"type":"required_status_checks","parameters":{"strict":true,"contexts":["integration"]}}]`, false, false},
	} {
		set, err := parseSet("branch", "active", `{"ref_name":{"include":["main"]}}`, tc.rules, "main")
		if err != nil {
			t.Fatal(err)
		}
		if _, ok, e := mergeRequirements(admin, protectionRow{}, []ruleSet{set}, "main", tc.fresh); e != nil || ok != tc.want {
			t.Fatal(tc)
		}
		if _, ok, e := mergeRequirements(admin, protectionRow{}, []ruleSet{set}, "other", tc.fresh); e != nil || !ok {
			t.Fatal(tc)
		}
	}
	set, err := parseSet("branch", "active", `{"ref_name":{"include":["main"]}}`, `[{"type":"required_status_checks","parameters":{"strict":true,"contexts":["integration"]}}]`, "main")
	names, ok, e := mergeRequirements(user, protectionRow{checks: `{"contexts":["ci"]}`}, []ruleSet{set}, "main", true)
	if e != nil || err != nil || !ok || !names["integration"] || !names["ci"] {
		t.Fatal(names, err)
	}
}

func TestRejectBrokenMergePolicy(t *testing.T) {
	for _, role := range []repoRole{adminRole, writeRole} {
		for _, row := range []protectionRow{{review: `{"required_approving_review_count":-1}`}, {restriction: "["}, {checks: `{"bad":1}`}} {
			if _, ok, e := mergeRequirements(actor{role: role}, row, nil, "main", true); ok || e != errState {
				t.Fatal(ok, e)
			}
		}
	}
	for _, facts := range []pushFacts{{}, {ready: true, archived: true}, {ready: true, disabled: true}} {
		if ok, e := (policyRead{}).mergeAllowed(t.Context(), actor{role: writeRole}, facts, "main", "", true); ok || e != nil {
			t.Fatal(ok, e)
		}
	}
	for _, role := range []repoRole{readRole, adminRole + 1} {
		if ok, e := (policyRead{}).mergeAllowed(t.Context(), actor{role: role}, pushFacts{ready: true}, "main", "", true); ok || e != nil {
			t.Fatal(ok, e)
		}
	}
}
