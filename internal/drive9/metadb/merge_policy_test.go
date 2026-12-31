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
		if _, ok := mergeRequirements(tc.who, tc.row, nil, "main", tc.fresh); ok != tc.want {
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
		if _, ok := mergeRequirements(admin, protectionRow{}, []ruleSet{set}, "main", tc.fresh); ok != tc.want {
			t.Fatal(tc)
		}
		if _, ok := mergeRequirements(admin, protectionRow{}, []ruleSet{set}, "other", tc.fresh); !ok {
			t.Fatal(tc)
		}
	}
	set, err := parseSet("branch", "active", `{"ref_name":{"include":["main"]}}`, `[{"type":"required_status_checks","parameters":{"strict":true,"contexts":["integration"]}}]`, "main")
	names, ok := mergeRequirements(user, protectionRow{checks: `{"contexts":["ci"]}`}, []ruleSet{set}, "main", true)
	if err != nil || !ok || !names["integration"] || !names["ci"] {
		t.Fatal(names, err)
	}
}
