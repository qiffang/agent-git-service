package gateway

import (
	"context"
	"errors"
	"strings"
	"testing"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"google.golang.org/protobuf/proto"
)

func TestSubject(t *testing.T) {
	for _, tc := range []struct {
		kind, id string
		ok       bool
	}{
		{"workspace_owner", "drive9_owner:ws+%3A", true},
		{"workspace_owner", "drive9_owner:another", false},
		{"scoped_api_key", "drive9_apikey:k%2B", true},
		{"scoped_api_key", "drive9_apikey:other", false},
		{"scoped_api_key", "drive9_owner:ws+%3A", false},
		{"credential_lineage", "mcp_oauth:family1", true},
		{"credential_lineage", "iam%3Aorg:x%3Ay%7C%00%0D%0A", true},
		{"credential_lineage", "iam:a:b", false},
		{"credential_lineage", "iam:", false},
		{"credential_lineage", ":a", false},
		{"credential_lineage", "iam:a%20b", false},
		{"credential_lineage", "iam:a%3ab", false},
		{"credential_lineage", "iam:%zz", false},
		{"system_maint", "drive9_maint:gc", false},
		{"external_subject", "mcp_oauth:family1", false}, {"unknown", "x:y", false},
	} {
		st := &pb.SessionStart{Scope: &pb.WorkspaceScope{TenantId: "t", FsId: "ws :", FsGeneration: 1}, Principal: &pb.VerifiedPrincipal{Space: "gs1", SubjectType: tc.kind, SubjectId: tc.id, ApiKeyId: "k+"}}
		key, e := ForegroundSubject(st)
		if tc.ok {
			if e != nil || key.ID != st.Principal.SubjectId || key.Type != tc.kind {
				t.Error(tc, e)
			}
		} else if !errors.Is(e, ErrDenied) {
			t.Error(tc, e)
		}
	}
}
func TestMappingScope(t *testing.T) {
	_, _, _, st := setup(t, func(context.Context, *Operation) error { return nil })
	st.Principal.SubjectId = "mcp_oauth:first"
	key, e := ForegroundSubject(st)
	if e != nil {
		t.Fatal(e)
	}
	for _, tc := range []string{"ticket", "another family", "another tenant", "another workspace", "another type"} {
		ticket := proto.Clone(st).(*pb.SessionStart)
		ticket.Principal.ScopedRepoName = "repo"
		ticket.Principal.AllowedActions = []string{"read"}
		switch tc {
		case "another family":
			ticket.Principal.SubjectId = "mcp_oauth:second"
		case "another tenant":
			ticket.Scope.TenantId = "t2"
		case "another workspace":
			ticket.Scope.FsId = "ws2"
		case "another type":
			ticket.Principal.SubjectType = "workspace_owner"
			ticket.Principal.SubjectId = "drive9_owner:ws"
		}
		got, err := ForegroundSubject(ticket)
		if err != nil || (got == key) != (tc == "ticket") {
			t.Error(tc, got, err)
		}
	}
}
func TestRejectBeforeAuthority(t *testing.T) {
	s, w, a, st := setup(t, func(context.Context, *Operation) error { panic("unexpected handler") })
	st.Principal.SubjectType = "workspace_owner"
	st.Principal.SubjectId = "drive9_owner:other"
	if e := s.Handle(w); e != nil || a.admitted.Load() != 0 || len(w.out) != 1 || (<-w.out).GetRejected().GetHttpStatus() != 403 {
		t.Fatal(e)
	}
}
func TestDeleteConfirmation(t *testing.T) {
	zero := strings.Repeat("0", 40)
	i := receive.Intent{Updates: []receive.Update{{Ref: "refs/heads/old", Old: strings.Repeat("1", 40), New: zero}}}
	for _, oid := range []string{"", zero, zero[:39]} {
		st, e := validateRefs(i, []*pb.RefPublishStatus{{RefName: i.Updates[0].Ref, Ok: true, CommittedOid: oid}})
		if oid == zero {
			if e != nil || !st[i.Updates[0].Ref] {
				t.Fatal(st, e)
			}
		} else if !errors.Is(e, receive.ErrUnknown) {
			t.Fatal(oid, e)
		}
	}
}

func TestSpacePart(t *testing.T) {
	for _, s := range []string{"", ".", "..", "/", "a:b", "a%b", "a b", "a\\b", "a\x01", "a\u3000b", strings.Repeat("s", 256)} {
		if validSpace(s) {
			t.Error(s)
		}
	}
	if !validSpace("gs1") || !validSpace(strings.Repeat("a", 255)) {
		t.Fatal("valid space rejected")
	}
}
