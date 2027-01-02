package metadb

import (
	"encoding/json"
	"testing"
)

func TestProtectionInput(t *testing.T) {
	for _, body := range []string{`{}`, `{"restrictions":null,"required_status_checks":null,"required_pull_request_reviews":null}`} {
		if p, status := protectionInput([]byte(body)); status != 0 || p != (protectionRow{}) {
			t.Fatal(body, p, status)
		}
	}
	body := `{"enforce_admins":true,"required_signatures":true,"allow_force_pushes":true,"allow_deletions":true,"restrictions":{"users":["a"]},"required_pull_request_reviews":{"required_approving_review_count":6,"bypass_pull_request_allowances":{"teams":["writers"]}},"required_status_checks":{"contexts":["build"]}}`
	p, status := protectionInput([]byte(body))
	if status != 0 {
		t.Fatal(status)
	}
	out, err := json.Marshal(p.response())
	if err != nil {
		t.Fatal(err)
	}
	again, status := protectionInput(out)
	if status != 0 || again != p || !p.guard.enforceAdmins || !p.guard.needsSignature || !p.guard.allowForce || !p.guard.allowDelete || p.restriction == "" || p.review == "" || p.checks == "" {
		t.Fatal(string(out), status)
	}
	for _, body := range []string{`{`, `{"enforce_admins":true`, `{}{}`, `{"enforce_admins":true} garbage`, `{"enforce_admins":true,"bad":`, `[]`, `null`, `"x"`, `1`} {
		if _, status := protectionInput([]byte(body)); status != 400 {
			t.Error(body, status)
		}
	}
	for _, body := range []string{
		`{"extra":null}`, `{"Enforce_admins":false}`, `{"allow_deletions":null}`, `{"required_signatures":1}`, `{"allow_force_pushes":"true"}`,
		`{"restrictions":null,"restrictions":{}}`, `{"restrictions":[]}`, `{"restrictions":{"users":null}}`, `{"restrictions":{"apps":[" "]}}`, `{"restrictions":{"teams":[" "]}}`,
		`{"required_pull_request_reviews":{"required_approving_review_count":-1}}`, `{"required_pull_request_reviews":{"required_approving_review_count":7}}`, `{"required_pull_request_reviews":{"bypass_pull_request_allowances":{"users":[""]}}}`,
		`{"required_status_checks":{"checks":[{}]}}`, `{"required_status_checks":{"contexts":[" "]}}`, `{"required_status_checks":{"strict":true,"strict":false}}`, `{"required_status_checks":{"unknown":true}}`,
	} {
		if _, status := protectionInput([]byte(body)); status != 422 {
			t.Error(body, status)
		}
	}
}
