package metadb

import (
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

func (f *fake) policyRows(q string, args []driver.NamedValue) (driver.Rows, error) {
	if args[0].Value != "t" || args[1].Value != "ws" {
		f.t.Fatal("wrong scope")
	}
	tc := f.fail
	result := func(v ...driver.Value) (driver.Rows, error) { return &row{data: v, done: len(v) == 0}, nil }
	if q == tc {
		return nil, io.ErrUnexpectedEOF
	}
	org := strings.HasPrefix(tc, "org")
	switch q {
	case userQuery:
		if tc == "user case" {
			return result("user", "owner-gs1")
		}
		if tc == "invalid login" {
			return result("User", "bad/login")
		}
		if tc == "org missing owner" && args[2].Value == int64(8) {
			return result()
		}
		if tc == "organization actor" {
			return result("Organization", "group")
		}
		if tc == "missing user" {
			return result()
		}
		if args[2].Value == int64(8) {
			if org {
				return result("Organization", "group")
			}
			return result("User", "group")
		}
		return result("User", "owner-gs1")
	case repoQuery:
		if tc == "repo case" {
			return result(int64(9), "Demo", "owner-gs1/Demo", "main", false, false)
		}
		if tc == "bad full" {
			return result(int64(9), "demo", "other/demo", "main", false, false)
		}
		if tc == "missing repo" {
			return result()
		}
		if org || strings.HasPrefix(tc, "restrict") || tc == "collab" || tc == "personal" || tc == "reader" || tc == "triage" {
			return result(int64(8), "demo", "group/demo", "main", false, false)
		}
		def := "refs/heads/main"
		if f.ownerTx.businessBranch != "" {
			def = f.ownerTx.businessBranch
		}
		if tc == "bad default" {
			def = " "
		}
		return result(int64(9), "demo", "owner-gs1/demo", def, strings.HasPrefix(tc, "archived") || tc == "late archive" && f.ownerTx.pr.pending == "op", tc == "disabled" || (tc == "late disabled" || tc == "cleanup failure") && f.ownerTx.pr.pending == "op")
	case orgQuery:
		if !org {
			f.t.Fatal("personal repository used org role")
		}
		if tc == "org default" {
			return result("member", "write")
		}
		if tc == "org admin" {
			return result("owner", "none")
		}
		return result()
	case collabQuery:
		if tc == "restrict admin" {
			return result("admin")
		}
		if tc == "bad grant" {
			return result("unknown")
		}
		if tc == "reader" {
			return result("read")
		}
		if tc == "triage" {
			return result("triage")
		}
		if tc == "collab" {
			return result("write")
		}
		return result()
	case membersQuery:
		if !org {
			f.t.Fatal("personal repository used team")
		}
		return result(int64(7))
	case teamQuery:
		if tc == "org dangling" {
			return result()
		}
		if tc == "org unrelated" {
			return result(int64(3), "dev")
		}
		return result(int64(8), "dev")
	case grantQuery:
		if tc == "org team" {
			return result("maintain")
		}
		return result()
	case rulesQuery:
		if tc == "rule" || tc == "malformed" {
			rules := "[{\"type\":\"non_fast_forward\"}]"
			if tc == "malformed" {
				rules = "["
			}
			return result("branch", "active", "{\"ref_name\":{\"include\":[\"~ALL\"]}}", rules)
		}
		return result()
	case branchQuery:
		wantBranch := "topic"
		if f.owner != nil && f.owner.pr.Number != 0 {
			wantBranch = f.owner.pr.Base.Ref
		}
		if args[3].Value != wantBranch {
			f.t.Fatal("wrong branch")
		}
		if strings.HasPrefix(tc, "restrict") || tc == "rest restrictions" {
			return result(tc == "restrict enforced", false, false, false, `{"users":["another"]}`, "", "")
		}
		if tc == "org team" {
			return result(true, false, false, false, "{\"teams\":[\"DEV\"]}", "", "")
		}
		if tc == "signature" || tc == "late signature" && f.ownerTx.pr.pending == "op" {
			return result(false, true, true, true, "", "", "")
		}
		if tc == "checks" || tc == "tie" || tc == runQuery || tc == statusQuery {
			return result(true, false, false, false, "", "", "{\"contexts\":[\"ci\"]}")
		}
		return result()
	case statusQuery, runQuery:
		if args[3].Value != strings.Repeat("2", 40) || args[4].Value != "ci" {
			f.t.Fatal("wrong status tuple")
		}
		now := time.Unix(100, 0)
		if q == statusQuery {
			return result(now, "success")
		}
		if tc != "tie" {
			now = now.Add(-time.Second)
		}
		return result(now, "completed", "failure")
	}
	panic(q)
}

func TestScopedPushPolicy(t *testing.T) {
	const reject, ff, force = gateway.RejectRef, gateway.RequireFastForward, gateway.PermitForceOrDelete
	for _, tc := range []struct {
		name string
		want gateway.RefDecision
	}{
		{"owner", force}, {"personal", force}, {"org default", force}, {"org admin", force}, {"org team", ff}, {"org unrelated", force}, {"collab", force}, {"archived", reject}, {"disabled", reject}, {"signature", reject}, {"checks", ff}, {"tie", reject}, {"rule", ff},
		{"missing user", 99}, {"missing repo", 99}, {"bad default", 99}, {"malformed", 99}, {statusQuery, 99}, {runQuery, 99}, {branchQuery, 99}, {collabQuery, 99}, {rulesQuery, 99},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, f, s, _ := creationSetup(t)
			f.owner.repo = reservation{id: 10, op: "create:old", ready: true}
			f.fail = tc.name
			a, e := d.a.Store.WithPushPolicy(d.a.policy)
			if e != nil {
				t.Fatal(e)
			}
			s.HttpRequest = &pb.HttpRequestMeta{Path: "/gs1/demo.git/git-receive-pack", Method: "POST", HasBody: true, ContentLength: -1}
			u := receive.Update{Ref: "refs/heads/topic", Old: strings.Repeat("1", 40), New: strings.Repeat("2", 40)}
			s.PushIntent = &pb.FrozenPushIntent{Refs: []*pb.ExpectedRefIntent{{RefName: u.Ref, OldOid: u.Old, NewOid: u.New}}}
			got, e := a.AuthorizeRefs(t.Context(), s, 7, "10", "proc_receive", []receive.Update{u})
			if tc.want == 99 {
				if e == nil || got != nil || errors.Is(e, gateway.ErrDenied) {
					t.Fatal(got, e)
				}
			} else if e != nil || len(got) != 1 || got[u] != tc.want {
				t.Fatal(got, e)
			}
		})
	}
}

func TestDrive9PushRoles(t *testing.T) {
	for _, tc := range []struct {
		kind, id, scenario string
		want               gateway.RefDecision
	}{
		{"workspace_owner", "drive9_owner:ws", "restrict", gateway.RequireFastForward},
		{"workspace_owner", "drive9_owner:ws", "restrict enforced", gateway.RejectRef},
		{"scoped_api_key", "drive9_apikey:k", "personal", gateway.PermitForceOrDelete},
		{"scoped_api_key", "drive9_apikey:k", "restrict", gateway.RejectRef},
		{"scoped_api_key", "drive9_apikey:k", "restrict admin", gateway.RequireFastForward},
		{"credential_lineage", "iam:actor", "reader", gateway.PermitForceOrDelete},
		{"credential_lineage", "iam:actor", "restrict", gateway.RejectRef},
	} {
		t.Run(tc.kind+"/"+tc.scenario, func(t *testing.T) {
			d, f, s, _ := creationSetup(t)
			f.owner.repo = reservation{id: 10, op: "create:old", ready: true}
			f.owner.subjectType, f.owner.subjectID = tc.kind, tc.id
			if tc.kind == "workspace_owner" {
				f.owner.subjectID += ":gs1"
			}
			if tc.kind != "workspace_owner" {
				f.owner.owner = 8
			}
			f.fail = tc.scenario
			s.Principal.SubjectType, s.Principal.SubjectId = tc.kind, tc.id
			if tc.kind == "scoped_api_key" {
				s.Principal.ApiKeyId = "k"
			}
			a, err := d.a.Store.SmartAuthority()
			if err != nil {
				t.Fatal(err)
			}
			s.HttpRequest = &pb.HttpRequestMeta{Path: "/gs1/demo.git/git-receive-pack", Method: "POST", HasBody: true, ContentLength: -1}
			u := receive.Update{Ref: "refs/heads/topic", Old: strings.Repeat("1", 40), New: strings.Repeat("2", 40)}
			s.PushIntent = &pb.FrozenPushIntent{Refs: []*pb.ExpectedRefIntent{{RefName: u.Ref, OldOid: u.Old, NewOid: u.New}}}
			if err = a.Check(t.Context(), s, 7); err != nil {
				t.Fatal(err)
			}
			got, err := a.AuthorizeRefs(t.Context(), s, 7, "10", "proc_receive", []receive.Update{u})
			if err != nil || len(got) != 1 || got[u] != tc.want {
				t.Fatal(got, err)
			}
		})
	}
}
