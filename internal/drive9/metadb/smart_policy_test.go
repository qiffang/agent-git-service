package metadb

import (
	"errors"
	"io"
	"testing"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
)

func TestSmartAuthorityEnrollment(t *testing.T) {
	for _, tc := range []string{"first", "concurrent", "invalid owner", "orphan", "stale", "disabled", "route", "expired", "zero epoch"} {
		t.Run(tc, func(t *testing.T) {
			store, f := fixture(t, "")
			f.owner = &ownerRows{epoch: 7, next: 9, repoNext: 11}
			a, err := store.SmartAuthority()
			if err != nil {
				t.Fatal(err)
			}
			s := ownerStart()
			r, _ := gateway.OwnerDiscovery(s)
			switch tc {
			case "first":
				epoch, err := a.Admit(t.Context(), s)
				if err != nil || epoch != 7 || f.owner.owner != 9 {
					t.Fatal(epoch, err, f.owner)
				}
				if err = a.Check(t.Context(), s, epoch); err != nil {
					t.Fatal(err)
				}
				f.owner.repo = reservation{id: 10, op: "create:old"}
				if err = a.Check(t.Context(), s, epoch); err != nil {
					t.Fatal(err)
				}
				f.owner.repo.ready = true
				if err = a.Check(t.Context(), s, epoch); err != nil {
					t.Fatal(err)
				}
				f.fail = "archived"
				if err = a.Check(t.Context(), s, epoch); !errors.Is(err, gateway.ErrDenied) {
					t.Fatal(err)
				}
				return
			case "orphan":
				f.owner.repo = reservation{id: 10, op: "create:old"}
				if _, err = a.Admit(t.Context(), s); !errors.Is(err, errState) || f.owner.owner != 0 {
					t.Fatal(err)
				}
				return
			case "concurrent", "invalid owner":
				f.owner.owner = 9
				f.owner.enabled = true
				var want error
				if tc == "invalid owner" {
					f.owner.owner = -1
					want = errState
				}
				if err = a.policy.(OwnerPolicy).AuthorizeEnrollment(t.Context(), s, r, 7); !errors.Is(err, want) {
					t.Fatal(err)
				}
				return
			case "disabled":
				f.owner.owner = 9
			case "stale":
				f.owner.epoch++
			case "route":
				r.Repo = "other"
			case "expired":
				s.Limits.DeadlineUnixMs = 1
			}
			epoch := uint64(7)
			if tc == "zero epoch" {
				epoch = 0
			}
			if err = a.policy.(OwnerPolicy).AuthorizeEnrollment(t.Context(), s, r, epoch); !errors.Is(err, gateway.ErrDenied) {
				t.Fatal(err)
			}
		})
	}
}

func TestSmartRepositoryAccess(t *testing.T) {
	denied := gateway.ErrDenied
	for _, tc := range []struct {
		name        string
		read, write error
	}{
		{"user case", errState, errState},
		{"invalid login", errState, errState},
		{"organization actor", errState, errState},
		{"missing user", errState, errState},
		{"org missing owner", errState, errState},
		{"repo case", errState, errState},
		{"bad full", errState, errState},
		{"bad grant", errState, errState},
		{"org dangling", errState, errState},
		{"owner", nil, nil},
		{"personal", nil, nil},
		{"reader", nil, nil},
		{"triage", nil, nil},
		{"collab", nil, nil},
		{"org team", nil, nil},
		{"org unrelated", nil, nil},
		{"org default", nil, nil},
		{"archived", nil, denied},
		{"disabled", denied, denied},
		{"missing repo", errState, errState},
		{repoQuery, io.ErrUnexpectedEOF, io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, f, s, _ := creationSetup(t)
			f.owner.repo = reservation{id: 10, op: "create:old", ready: true}
			f.fail = tc.name
			a, err := d.a.Store.SmartAuthority()
			if err != nil {
				t.Fatal(err)
			}
			for _, service := range []string{"git-upload-pack", "git-receive-pack"} {
				want := tc.read
				if service == "git-receive-pack" {
					want = tc.write
				}
				for _, method := range []string{"GET", "POST"} {
					s.HttpRequest = &pb.HttpRequestMeta{Method: method, Path: "/gs1/demo.git/info/refs", RawQuery: "service=" + service}
					s.PushIntent = nil
					if method == "POST" {
						s.HttpRequest = &pb.HttpRequestMeta{Method: method, Path: "/gs1/demo.git/" + service, HasBody: true, ContentLength: -1}
						if service == "git-receive-pack" {
							s.PushIntent = &pb.FrozenPushIntent{Refs: []*pb.ExpectedRefIntent{{RefName: "refs/heads/topic"}}}
						}
					}
					if err = a.Check(t.Context(), s, 7); !errors.Is(err, want) {
						t.Fatalf("%s %s: got %v want %v", method, service, err, want)
					}
				}
			}
		})
	}
}

func TestSmartPolicyRejects(t *testing.T) {
	d, f, s, _ := creationSetup(t)
	p := smartPolicy{d.a.Store}
	check := func() {
		t.Helper()
		if err := p.Authorize(t.Context(), s, 9, 7); !errors.Is(err, gateway.ErrDenied) {
			t.Fatal(err)
		}
	}
	s.HttpRequest.RawQuery = "service=git-upload-pack"
	check()
	f.owner.repo = reservation{id: 10, op: "create:old"}
	check()
	s.HttpRequest = &pb.HttpRequestMeta{Method: "POST", Path: "/gs1/demo.git/git-receive-pack", HasBody: true, ContentLength: -1}
	s.PushIntent = &pb.FrozenPushIntent{Refs: []*pb.ExpectedRefIntent{{RefName: "refs/heads/topic"}}}
	check()
	f.owner.repo.ready = true
	s.PushIntent = nil
	check()
	s.PushIntent = &pb.FrozenPushIntent{}
	check()
	s.HttpRequest = ownerStart().HttpRequest
	check()
	s.PushIntent = nil
	s.Principal.SubjectType = "credential_lineage"
	s.Principal.SubjectId = "issuer:id"
	f.owner.repo.ready = false
	if err := p.Authorize(t.Context(), s, 9, 7); !errors.Is(err, errState) {
		t.Fatal("key shares owner ID", err)
	}
	f.owner.owner = 8
	if err := p.Authorize(t.Context(), s, 9, 7); err != nil {
		t.Fatal(err)
	}
	s.Principal.AllowedActions = []string{"read", "write"}
	check()
	s.Scope = nil
	check()
	s = nil
	check()
}

func TestSmartPolicyState(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{"owner mismatch", errState}, {"stale epoch", gateway.ErrDenied},
		{"expired", gateway.ErrDenied},
		{"missing limits", gateway.ErrDenied},
		{"zero user", gateway.ErrDenied},
		{"space disabled", gateway.ErrDenied},
		{"missing space", gateway.ErrDenied},
		{"wrong generation", errState},
		{"invalid repo", errState},
		{"invalid operation", errState},
		{"wrong scope", gateway.ErrDenied},
		{"readonly", gateway.ErrDenied},
		{"no create", gateway.ErrDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, f, s, _ := creationSetup(t)
			p := smartPolicy{d.a.Store}
			uid := int64(9)
			switch tc.name {
			case "owner mismatch":
				f.owner.owner++
			case "stale epoch":
				f.owner.epoch++
			case "expired":
				s.Limits.DeadlineUnixMs = 1
			case "missing limits":
				s.Limits = nil
			case "zero user":
				uid = 0
			case "space disabled":
				f.owner.enabled = false
			case "missing space":
				f.owner.owner = 0
			case "wrong generation":
				f.owner.genOffset++
			case "invalid repo":
				f.owner.repo = reservation{id: -1, op: "create:old"}
			case "invalid operation":
				f.owner.repo = reservation{id: 10, op: "old"}
			case "wrong scope":
				s.Principal.ScopedRepoName = "other"
			case "readonly":
				s.Principal.WorkspaceReadOnly = true
			case "no create":
				s.Principal.AllowedActions = []string{"read", "write"}
			}
			if err := p.Authorize(t.Context(), s, uid, 7); !errors.Is(err, tc.want) {
				t.Fatalf("got %v want %v", err, tc.want)
			}
		})
	}
}
