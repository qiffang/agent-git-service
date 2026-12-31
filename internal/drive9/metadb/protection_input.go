package metadb

import (
	"bytes"
	"encoding/json"
	"strings"
)

// ReadRESTBody has already checked JSON syntax and the 64 KiB limit.
// Only the three top-level policy objects may be null.
func protectionInput(body []byte) (protectionRow, int) {
	var row protectionRow
	d := json.NewDecoder(bytes.NewReader(body))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return row, 400
	}
	seen := map[string]bool{}
	for d.More() {
		tok, err := d.Token()
		key, ok := tok.(string)
		if err != nil || !ok || seen[key] {
			return protectionRow{}, 422
		}
		seen[key] = true
		var raw json.RawMessage
		if d.Decode(&raw) != nil || !row.setField(key, string(raw)) {
			return protectionRow{}, 422
		}
	}
	return row, 0
}

func (p *protectionRow) setField(key, raw string) bool {
	switch key {
	case "enforce_admins":
		return decodePolicy(raw, &p.guard.enforceAdmins) == nil
	case "required_signatures":
		return decodePolicy(raw, &p.guard.needsSignature) == nil
	case "allow_force_pushes":
		return decodePolicy(raw, &p.guard.allowForce) == nil
	case "allow_deletions":
		return decodePolicy(raw, &p.guard.allowDelete) == nil
	case "restrictions":
		if raw == "null" {
			return true
		}
		var a actors
		if decodePolicy(raw, &a) != nil || !validMembers(a) {
			return false
		}
		p.restriction = raw
	case "required_pull_request_reviews":
		if raw == "null" {
			return true
		}
		var r reviews
		if decodePolicy(raw, &r) != nil || r.Count < 0 || r.Count > 6 || !validMembers(r.Bypass) {
			return false
		}
		p.review = raw
	case "required_status_checks":
		if raw == "null" {
			return true
		}
		var s statusRequirements
		if decodePolicy(raw, &s) != nil {
			return false
		}
		if _, err := s.contexts(); err != nil {
			return false
		}
		p.checks = raw
	default:
		return false
	}
	return true
}

// Reads ignore legacy empty team entries. New policies must not store them.
func validMembers(a actors) bool {
	for _, team := range a.Teams {
		if strings.TrimSpace(team) == "" {
			return false
		}
	}
	_, _, err := a.match(actor{})
	return err == nil
}
