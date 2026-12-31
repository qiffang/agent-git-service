package metadb

import (
	"context"
	"crypto/hkdf"
	"crypto/sha256"
	"strings"
	"testing"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
)

func TestRESTCreate(t *testing.T) {
	key, err := hkdf.Key(sha256.New, []byte("fixture"), nil, "drive9:ags-session-signing-v1", 32)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, body string
		status     int32
		binds      int
	}{
		{"new", `{"name":"demo","private":true,"description":"hello"}`, 201, 1},
		{"key", `{"name":"demo"}`, 201, 1},
		{"scope", `{"name":"other"}`, 403, 0},
		{"invalid", `{"name":"Demo"}`, 422, 0},
		{"private", `{"name":"demo","private":false}`, 422, 0},
		{"bad branch", `{"name":"demo","default_branch":"a..b"}`, 422, 0},
		{"syntax", "{", 400, 0},
		{"too large", "", 413, 0},
		{"denied", `{"name":"demo"}`, 403, 1},
		{"develop", `{"name":"demo","default_branch":"develop"}`, 201, 1},
		{"ready", `{"name":"demo"}`, 422, 1},
		{"disabled", `{"name":"demo"}`, 403, 0},
		{"committed", `{"name":"demo","default_branch":"new"}`, 422, 1},
		{"aborted", `{"name":"demo","default_branch":"new"}`, 201, 1},
		{"busy", `{"name":"demo"}`, 409, 1},
		{"not found", `{"name":"demo"}`, 404, 1},
		{"read denied", `{"name":"demo"}`, 403, 1},
		{"unknown field", `{"name":"demo","auto_init":true}`, 422, 0},
		{"null", `{"name":"demo","description":null}`, 422, 0},
		{"type", `{"name":"demo","description":1}`, 422, 0},
		{"null private", `{"name":"demo","private":null}`, 422, 0},
		{"duplicate", `{"name":"demo","name":"demo"}`, 422, 0},
		{"array", `[]`, 400, 0}, {"literal", "null", 400, 0},
		{"unknown", `{"name":"demo"}`, 503, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, f := fixture(t, "")
			d := &ownerRows{epoch: 7, next: 9, repoNext: 11}
			f.owner = d
			st := ownerStart()
			if tc.name == "key" {
				d.subjectType, d.subjectID = "scoped_api_key", "drive9_apikey:k"
				st.Principal.SubjectType, st.Principal.SubjectId, st.Principal.ApiKeyId = d.subjectType, d.subjectID, "k"
			}
			backend := &creationBackend{t: t, expected: "create:old"}
			ready := tc.name == "not found" || tc.name == "ready" || tc.name == "disabled" || tc.name == "busy" || tc.name == "read denied"
			pending := tc.name == "unknown" || tc.name == "committed" || tc.name == "aborted"
			if ready || pending {
				d.owner, d.user, d.next, d.enabled, d.login = 9, 9, 10, true, "owner-gs1"
				d.repo = reservation{id: 10, op: backend.expected, branch: "original", ready: ready}
				if ready {
					d.businessBranch = "refs/heads/original"
					d.fullName = "owner-gs1/demo"
				}
				if tc.name == "disabled" {
					f.fail = "disabled"
				}
				if tc.name == "committed" {
					backend.outcome = pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED
				}
				if tc.name == "aborted" {
					backend.outcome = pb.OperationOutcome_OPERATION_OUTCOME_ABORTED
				}
			}
			a, err := store.SmartAuthority()
			if err != nil {
				t.Fatal(err)
			}
			ep, err := (gateway.Transport{}).SmartEndpoints("fixture", a, "localhost:12345", func(ctx context.Context, op *gateway.Operation, s *gateway.Server, _ pb.Drive9GitBackendClient) error {
				return a.createRepo(ctx, op, s, backend)
			})
			if err != nil {
				t.Fatal(err)
			}
			defer ep.Listener.Stop()
			defer ep.Backend.Close()
			st.ProtocolVersion = 1
			st.Limits.MaxFrameBytes = 4096
			st.Limits.MaxInflightOps = 1
			st.Limits.MaxPushBytes = 1 << 20
			st.HttpRequest = &pb.HttpRequestMeta{Method: "POST", Path: "/api/v3/user/repos", HasBody: true, ContentLength: int64(len(tc.body)), PublicBaseUrl: "https://host/git/gs1"}
			if tc.name == "too large" {
				st.HttpRequest.ContentLength = 65537
			}
			w := signedStream(t, st, key, false)
			w.requestBody = tc.body
			if tc.name == "busy" {
				w.bindError = "ERR_REPO_WRITE_BUSY"
			}
			if tc.name == "not found" {
				w.bindError = "ERR_REPO_NOT_FOUND"
			}
			if tc.name == "read denied" {
				w.bindError = "ERR_REPO_READ_REQUIRED"
			}
			if tc.name == "denied" {
				w.bindError = "ERR_REPO_CREATE_REQUIRED"
			}
			if err = ep.Gateway.Handle(w); err != nil || w.status != tc.status || w.binds != tc.binds || !w.finished {
				t.Fatal(err, w.status, w.binds, w.finished, string(w.body))
			}
			if pending && backend.calls != 1 || !pending && backend.calls != 0 {
				t.Fatal(backend.calls)
			}
			if ready || tc.name == "committed" {
				if !d.repo.ready || d.repo.id != 10 || d.repo.op != backend.expected || d.businessBranch != "refs/heads/original" || d.repoNext != 11 {
					t.Fatal(d)
				}
				if tc.binds == 1 && (w.bind.CreateIfMissing || w.bind.OpId != "op" || w.bind.Mode != pb.AccessMode_ACCESS_MODE_READ_WRITE || w.bind.RepoId != "10") {
					t.Fatal(w.bind)
				}
				return
			}
			branch := "main"
			if tc.name == "develop" {
				branch = "develop"
			}
			if tc.name == "aborted" {
				branch = "new"
				if d.repo.id != 10 || d.repoNext != 11 {
					t.Fatal(d)
				}
			}
			if tc.binds == 0 && tc.name != "unknown" && (d.repo.id != 0 || d.repoNext != 11 || d.fullName != "") {
				t.Fatal(d)
			}
			if tc.binds == 1 && (!w.bind.CreateIfMissing || w.bind.Mode != pb.AccessMode_ACCESS_MODE_READ_WRITE || w.bind.OpId != "create:op" || w.bind.DefaultBranch != "refs/heads/"+branch || d.repo.branch != branch) {
				t.Fatal(w.bind)
			}
			if tc.status == 201 && (d.businessBranch != "refs/heads/"+branch || !strings.Contains(string(w.body), `"default_branch":"`+branch+`"`) || !d.repo.ready || d.fullName != "owner-gs1/demo" || !strings.Contains(string(w.body), `"clone_url":"https://host/git/gs1/demo.git"`)) {
				t.Fatal(d, string(w.body))
			}
			if tc.status != 201 && (d.repo.ready || d.fullName != "") {
				t.Fatal(d)
			}
		})
	}
}

func TestInitialBranch(t *testing.T) {
	max := 1024 - len("refs/heads/")
	for _, b := range []string{"main", "refs", "feature/a", strings.Repeat("a", max)} {
		if !gateway.ValidShortBranch(b) {
			t.Error(b)
		}
	}
	for _, b := range []string{"", "refs/heads/topic", "refs/x", "a..b", "topic.lock", "a b", "x//y", "x\x7f", "非", strings.Repeat("a", max+1)} {
		if gateway.ValidShortBranch(b) {
			t.Error(b)
		}
	}
}
