package metadb

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/go-git/go-billy/v5"
	"github.com/go-git/go-billy/v5/memfs"
	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/storage/filesystem"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/repofs"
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
	h := &pb.HttpRequestMeta{Method: "GET", Path: "/api/v3/repos/gs1/demo/branches", PublicBaseUrl: "https://host/git/gs1"}
	s.HttpRequest = h
	if _, err = gateway.RESTRead(s); err != nil {
		t.Fatal(err)
	}
	target := readTarget{id: 10, space: "gs1", name: "demo", owner: 9}
	for _, tc := range []struct{ fail, query, want string }{
		{"signature", "", `[{"commit":{"sha":"` + sha + `"},"name":"topic","protected":true}]`},
		{"", "page=2&per_page=1", "[]"},
		{branchQuery, "", ""},
		{"disabled", "", ""},
	} {
		f.fail = tc.fail
		h.RawQuery = tc.query
		v, e := a.listBranches(t.Context(), scope{"t", "ws"}, target, h, session)
		if tc.want == "" {
			if e == nil || v != nil {
				t.Fatal(tc, v, e)
			}
			continue
		}
		data, enc := json.Marshal(v)
		if e != nil || enc != nil || string(data) != tc.want {
			t.Error(tc, string(data), e, enc)
		}
	}
	if err = session.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = session.BranchNames(t.Context()); !errors.Is(err, gitstore.ErrSession) {
		t.Fatal(err)
	}
}

func TestBranchPage(t *testing.T) {
	rows := []string{"z", "a", "b"}
	if page := branchPage(rows, "page=2&per_page=1"); len(page) != 1 || page[0] != "b" {
		t.Fatal(page)
	}
	if len(branchPage(rows, "page=9223372036854775807")) != 0 {
		t.Fatal("page overflow")
	}
	rows = make([]string, 101)
	if len(branchPage(rows, "")) != 30 || len(branchPage(rows, "per_page=101")) != 100 {
		t.Fatal("page bounds")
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

type branchPages struct {
	t        *testing.T
	count    int
	overflow bool
}

func (p *branchPages) Call(_ context.Context, r *pb.FsRequest) (*pb.FsResponse, error) {
	op := r.GetReadDir()
	if op == nil || op.Limit != 128 {
		p.t.Fatal("unexpected ref read")
	}
	switch op.RelPath {
	case "refs/heads":
		return &pb.FsResponse{Entries: []*pb.DirEntry{{Name: "topic", Attr: &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_DIR}}}}, nil
	case "refs/heads/topic":
	default:
		p.t.Fatal("unexpected subtree", op.RelPath)
	}
	if p.count > 4095 {
		p.t.Fatal("requested page after overflow")
	}
	page := &pb.FsResponse{}
	n := min(128, 4095-p.count)
	if p.count == 4095 {
		n = 1
	}
	for range n {
		p.count++
		page.Entries = append(page.Entries, &pb.DirEntry{Name: strconv.Itoa(p.count), Attr: &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_FILE}})
	}
	if p.count < 4095 || p.overflow {
		page.NextCursor = strconv.Itoa(p.count)
	}
	return page, nil
}

func TestBranchNameBudget(t *testing.T) {
	for _, overflow := range []bool{false, true} {
		pages := &branchPages{t: t, overflow: overflow}
		fs, err := repofs.New(t.Context(), pages, 256<<10, false)
		if err != nil {
			t.Fatal(err)
		}
		s, err := gitstore.BindRepository("gs2/demo", restFS{fs})
		if err != nil {
			t.Fatal(err)
		}
		names, err := s.BranchNames(t.Context())
		if overflow {
			if !errors.Is(err, gitstore.ErrBranchLimit) || names != nil || pages.count != 4096 {
				t.Fatal(len(names), err, pages.count)
			}
		} else if err != nil || len(names) != 4095 || names[4094] != "topic/4095" {
			t.Fatal(len(names), err)
		}
		if err = s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestBranchDepth(t *testing.T) {
	for _, depth := range []int{16, 17} {
		fs := memfs.New()
		if err := fs.MkdirAll("refs/heads"+strings.Repeat("/topic", depth), 0755); err != nil {
			t.Fatal(err)
		}
		s, err := gitstore.BindRepository("gs2/demo", restFS{fs})
		if err != nil {
			t.Fatal(err)
		}
		names, err := s.BranchNames(t.Context())
		if len(names) != 0 || depth == 16 && err != nil || depth == 17 && !errors.Is(err, gitstore.ErrBranchLimit) {
			t.Fatal(depth, names, err)
		}
		if err = s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
