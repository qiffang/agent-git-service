package metadb

import (
	"context"
	"errors"
	"strings"
	"testing"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

type branchPolicy struct {
	Policy
	evaluate func(*pb.SessionStart, uint64, string, string, []receive.Update) (map[receive.Update]gateway.RefDecision, error)
}

func (p branchPolicy) AuthorizeRefs(_ context.Context, s *pb.SessionStart, e uint64, id, source string, u []receive.Update) (map[receive.Update]gateway.RefDecision, error) {
	return p.evaluate(s, e, id, source, u)
}
func TestAuthorizeRefs(t *testing.T) {
	for _, tc := range []string{"subset", "no policy", "stale", "revoked", "replaced", "denied", "wrong id", "read only", "wrong old", "wrong new", "duplicate", "atomic subset", "other source", "failure"} {
		t.Run(tc, func(t *testing.T) {
			d, f, r, _ := creationSetup(t)
			f.owner.repo = reservation{id: 10, op: "create:original", ready: true}
			r.HttpRequest = &pb.HttpRequestMeta{Path: "/gs1/demo.git/git-receive-pack", Method: "POST", HasBody: true, ContentLength: -1}
			u := receive.Update{Ref: "refs/heads/main", Old: strings.Repeat("1", 40), New: strings.Repeat("0", 40)}
			r.PushIntent = &pb.FrozenPushIntent{Refs: []*pb.ExpectedRefIntent{{RefName: u.Ref, OldOid: u.Old, NewOid: u.New}, {RefName: "refs/heads/other", OldOid: u.Old, NewOid: u.New}}}
			called := false
			if tc != "no policy" {
				d.a.policy = branchPolicy{d.a.policy, func(s *pb.SessionStart, e uint64, id, source string, updates []receive.Update) (map[receive.Update]gateway.RefDecision, error) {
					called = true
					if s.Scope.FsId != "ws" || s.Scope.TenantId != "t" || e != 7 || id != "10" || source != "proc_receive" || len(updates) != 1 || updates[0] != u {
						t.Fatal("wrong policy input")
					}
					switch tc {
					case "revoked":
						f.owner.epoch++
					case "replaced":
						f.owner.repo.id++
					case "failure":
						return nil, errState
					case "denied":
						return map[receive.Update]gateway.RefDecision{u: gateway.RejectRef}, nil
					}
					return map[receive.Update]gateway.RefDecision{u: gateway.PermitForceOrDelete}, nil
				}}
			}
			source, id := "proc_receive", "10"
			updates := []receive.Update{u}
			switch tc {
			case "stale":
				f.owner.epoch++
			case "wrong id":
				id = "11"
			case "wrong old":
				updates[0].Old = u.New
			case "wrong new":
				updates[0].New = u.Old
			case "duplicate":
				updates = append(updates, u)
			case "atomic subset":
				r.PushIntent.Atomic = true
			case "read only":
				r.Principal.WorkspaceReadOnly = true
			case "other source":
				source = "go_commit"
			}
			got, err := d.a.AuthorizeRefs(t.Context(), r, 7, id, source, updates)
			switch tc {
			case "subset", "denied":
				if err != nil || !called || len(got) != 1 || (got[u] == gateway.PermitForceOrDelete) != (tc == "subset") {
					t.Fatal(got, err)
				}
			case "revoked", "replaced":
				if !called || got != nil || !errors.Is(err, gateway.ErrDenied) {
					t.Fatal(got, err)
				}
			case "failure", "no policy":
				if called != (tc == "failure") || got != nil || !errors.Is(err, errState) {
					t.Fatal(got, err)
				}
			default:
				if called || got != nil || !errors.Is(err, gateway.ErrDenied) {
					t.Fatal(got, err)
				}
			}
		})
	}
}

func TestSmartAuthorityDoesNotGrantInternalWrites(t *testing.T) {
	for _, path := range []string{"/gs1/demo.git/git-receive-pack", "/api/v3/repos/gs1/demo/git/commits"} {
		t.Run(path, func(t *testing.T) {
			d, f, r, _ := creationSetup(t)
			f.owner.repo = reservation{id: 10, op: "create:original", ready: true}
			r.HttpRequest = &pb.HttpRequestMeta{Path: path, Method: "POST", HasBody: true, ContentLength: -1}
			r.PushIntent = nil
			d.a.policy = branchPolicy{d.a.policy, func(*pb.SessionStart, uint64, string, string, []receive.Update) (map[receive.Update]gateway.RefDecision, error) {
				t.Fatal("internal write reached push policy")
				return nil, errState
			}}
			if b, err := d.a.ResolveRepository(t.Context(), r, 7, pb.RepoSlot_REPO_SLOT_PRIMARY); b != nil || !errors.Is(err, gateway.ErrDenied) {
				t.Fatal(b, err)
			}
			update := receive.Update{Ref: "refs/heads/main", Old: strings.Repeat("1", 40), New: strings.Repeat("2", 40)}
			if got, err := d.a.AuthorizeRefs(t.Context(), r, 7, "10", "go_commit", []receive.Update{update}); got != nil || !errors.Is(err, gateway.ErrDenied) {
				t.Fatal(got, err)
			}
		})
	}
}
