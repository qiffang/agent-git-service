package metadb

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/go-git/go-billy/v5"
	"github.com/go-git/go-billy/v5/memfs"
	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/storage/filesystem"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/gitstore"
)

type restFS struct{ fs billy.Filesystem }

func (f restFS) Filesystem() billy.Filesystem { return f.fs }
func (restFS) Check(ctx context.Context, write bool) error {
	if write {
		panic("unexpected write")
	}
	return ctx.Err()
}
func (restFS) PublishRef(context.Context, string, plumbing.Hash, plumbing.Hash) error {
	panic("publish")
}
func (restFS) Close() error { return nil }

func TestBoundRESTRead(t *testing.T) {
	fs := memfs.New()
	repo, err := git.Init(filesystem.NewStorage(fs, nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("a", 40)
	if err = repo.Storer.SetReference(plumbing.NewHashReference("refs/heads/topic", plumbing.NewHash(sha))); err != nil {
		t.Fatal(err)
	}
	session, err := gitstore.BindRepository("gs1/demo", restFS{fs})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	d, f, s, _ := creationSetup(t)
	f.owner.repo = reservation{id: 10, op: "create:old", ready: true}
	a, err := d.a.Store.SmartAuthority()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path, fail, want string
		status           int
	}{
		{"", "", `"clone_url":"https://host/git/gs1/demo.git"`, 200},
		{"/branches/topic", "", `"protected":false`, 200},
		{"/branches/topic", "signature", `"protected":true`, 200},
		{"/git/ref/heads/topic", "", `"sha":"` + sha + `"`, 200},
		{"/git/refs/heads/topic", "", `"ref":"refs/heads/topic"`, 200},
		{"/git/ref/heads/missing", "", "", 404},
		{"/branches/topic/protection", "signature", `"required_signatures":true`, 200},
		{"/branches/topic/protection", "rest restrictions", `"restrictions":{"users":["another"]}`, 200},
		{"/branches/topic/protection", "checks", `"required_status_checks":{"contexts":["ci"]}`, 200},
		{"/branches/topic/protection", "", "", 404},
		{"/branches/topic/protection", branchQuery, "", 503},
		{"", "disabled", "", 403},
		{"", "bad full", "", 503},
		{"", "invalid url", "", 503},
	} {
		f.fail = tc.fail
		s.HttpRequest = &pb.HttpRequestMeta{Method: "GET", Path: "/api/v3/repos/owner-gs1/demo" + tc.path, PublicBaseUrl: "https://host/git/gs1/"}
		if tc.fail == "invalid url" {
			s.HttpRequest.PublicBaseUrl = "file:///dir"
		}
		if err = a.Check(t.Context(), s, 7); err != nil {
			t.Fatal(tc, err)
		}
		r, err := gateway.RESTRead(s)
		if err != nil {
			t.Fatal(err)
		}
		target := readTarget{id: 10, space: "gs1", name: "demo", owner: 9}
		req, err := target.ResolveRepository(t.Context(), s, 7, 1)
		if err != nil || req.Mode != pb.AccessMode_ACCESS_MODE_READ_ONLY || req.CreateIfMissing || req.RepoId != "10" {
			t.Fatal(req, err)
		}
		v, err := a.readBound(t.Context(), scope{"t", "ws"}, target, r, s.HttpRequest.PublicBaseUrl, session)
		if tc.status != 200 {
			if err == nil || gateway.RESTStatus(err) != tc.status {
				t.Error(tc, v, err)
			}
			continue
		}
		body, e := json.Marshal(v)
		if err != nil || e != nil || !strings.Contains(string(body), tc.want) {
			t.Error(tc, string(body), err, e)
		}
	}
}

func TestRESTTargetRefusals(t *testing.T) {
	d, f, s, _ := creationSetup(t)
	a, _ := d.a.Store.SmartAuthority()
	s.HttpRequest = &pb.HttpRequestMeta{Method: "GET", Path: "/api/v3/repos/gs1/demo"}
	for _, ready := range []bool{false, true} {
		f.owner.repo = reservation{id: 10, op: "create:old", ready: ready}
		if ready {
			s.HttpRequest.Path = "/api/v3/repos/other/demo"
		}
		if err := a.Check(t.Context(), s, 7); !errors.Is(err, gateway.ErrNotFound) {
			t.Fatal(err)
		}
	}
}
