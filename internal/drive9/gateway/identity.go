package gateway

import (
	"net/url"
	"strings"
	"unicode"
	"unicode/utf8"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

// Subject is an exact mapping key, never a grant. A provider may identify
// an authorization family rather than a person. Never merge family IDs.
type Subject struct {
	TenantID, FSID string
	Type, ID       string
}

func canonicalPart(s string) bool {
	raw, err := url.QueryUnescape(s)
	return err == nil && raw != "" && url.QueryEscape(raw) == s
}

// ForegroundSubject excludes maintenance identities. The caller must verify
// the peer and session binding before looking up a mapping under this key.
func ForegroundSubject(start *pb.SessionStart) (Subject, error) {
	p, k := start.GetPrincipal(), start.GetScope()
	if p == nil || !validSpace(p.Space) || k == nil || !clean(k.TenantId) || !clean(k.FsId) || k.FsGeneration <= 0 {
		return Subject{}, ErrDenied
	}
	switch p.SubjectType {
	case "workspace_owner":
		if p.SubjectId != "drive9_owner:"+url.QueryEscape(k.FsId) {
			return Subject{}, ErrDenied
		}
	case "scoped_api_key":
		if !clean(p.ApiKeyId) || p.SubjectId != "drive9_apikey:"+url.QueryEscape(p.ApiKeyId) {
			return Subject{}, ErrDenied
		}
	case "credential_lineage":
		issuer, id, found := strings.Cut(p.SubjectId, ":")
		if !found || !canonicalPart(issuer) || !canonicalPart(id) {
			return Subject{}, ErrDenied
		}
	default:
		return Subject{}, ErrDenied
	}
	return Subject{TenantID: k.TenantId, FSID: k.FsId, Type: p.SubjectType, ID: p.SubjectId}, nil
}

func validSpace(s string) bool {
	return len(s) <= 255 && validPart(s) && utf8.ValidString(s) && !strings.ContainsAny(s, ":%") && strings.IndexFunc(s, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) < 0
}
