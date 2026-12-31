package metadb

import (
	"context"
	"crypto/hkdf"
	"crypto/sha256"
	"errors"
	"strings"
	"syscall"
	"testing"

	"github.com/go-git/go-billy/v5/memfs"
	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/cache"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/storage/filesystem"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"github.com/ngaut/agent-git-service/internal/gitstore"
)

func TestRefPreparation(t *testing.T) {
	fs := memfs.New()
	store := filesystem.NewStorage(fs, cache.NewObjectLRUDefault())
	if _, err := git.Init(store, nil); err != nil {
		t.Fatal(err)
	}
	commit := func(parents ...plumbing.Hash) plumbing.Hash {
		o := store.NewEncodedObject()
		c := &object.Commit{ParentHashes: parents, Message: "test"}
		if err := c.Encode(o); err != nil {
			t.Fatal(err)
		}
		h, err := store.SetEncodedObject(o)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	first := commit()
	tip := commit(first)
	next := commit(tip)
	if err := store.SetReference(plumbing.NewHashReference("refs/heads/topic", tip)); err != nil {
		t.Fatal(err)
	}
	session, err := gitstore.BindRepository("gs1/demo", restFS{fs})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	t.Run("pull snapshot", func(t *testing.T) {
		p := pull{Head: pullRef{"topic", first.String()}, Base: pullRef{"missing", first.String()}}
		if err := p.refresh(t.Context(), session, true); err != nil || p.Head.SHA != tip.String() || p.Base.SHA != first.String() {
			t.Fatal(p, err)
		}
		if err := p.refresh(t.Context(), session, false); !errors.Is(err, plumbing.ErrReferenceNotFound) {
			t.Fatal(err)
		}
	})
	patch := func(h plumbing.Hash) string { return "{\"sha\":\"" + h.String() + "\"}" }
	post := func(branch string) string { return "{\"ref\":\"refs/heads/" + branch + "\"," + patch(next)[1:] }
	for _, tc := range []struct {
		method, branch, body string
		code                 int
		force                bool
	}{
		{"POST", "", post("topic"), 422, false}, {"POST", "", post("new"), 0, false},
		{"PATCH", "missing", "{}", 404, false}, {"PATCH", "missing", "[]", 400, false}, {"PATCH", "topic", "{}", 422, false},
		{"PATCH", "topic", patch(tip), 0, false}, {"PATCH", "topic", patch(next), 0, false}, {"PATCH", "topic", patch(first), 422, false},
		{"PATCH", "topic", strings.Replace(patch(first), "}", ",\"force\":true}", 1), 0, true},
		{"PATCH", "topic", patch(plumbing.Hash{1}), 422, false},
		{"DELETE", "topic", "", 0, true}, {"DELETE", "missing", "", 404, false},
	} {
		var target refTarget
		if code := target.prepare(t.Context(), session, tc.method, tc.branch, []byte(tc.body)); code != tc.code || target.force != tc.force {
			t.Fatal(tc, code, target)
		}
		if tc.code == 0 && ((target.update.Old == zeroOID) != (tc.method == "POST") || (target.update.New == zeroOID) != (tc.method == "DELETE")) {
			t.Fatal(tc, target.update)
		}
	}
}

func TestRESTRefPolicy(t *testing.T) {
	d, f, st, _ := creationSetup(t)
	f.owner.repo = reservation{id: 10, op: "create:old", ready: true}
	st.HttpRequest = &pb.HttpRequestMeta{Method: "PATCH", Path: "/api/v3/repos/gs1/demo/git/refs/heads/topic"}
	u := receive.Update{Ref: "refs/heads/topic", Old: strings.Repeat("a", 40), New: strings.Repeat("2", 40)}
	target := &refTarget{readTarget: readTarget{10, 9, "gs1", "demo"}, store: d.a.Store, update: u}
	for _, tc := range []struct {
		mode  string
		force bool
		want  gateway.RefDecision
	}{
		{"", false, gateway.RequireFastForward}, {"", true, gateway.PermitForceOrDelete}, {"rule", true, gateway.RejectRef}, {"tie", false, gateway.RejectRef},
	} {
		f.fail = tc.mode
		target.force = tc.force
		got, err := target.AuthorizeRefs(t.Context(), st, 7, "10", "go_commit", []receive.Update{u})
		if err != nil || len(got) != 1 || got[u] != tc.want {
			t.Fatal(tc, got, err)
		}
	}
	for _, mode := range []string{"source", "id", "tuple", "epoch", "readonly"} {
		id, source, update, epoch := "10", "go_commit", u, uint64(7)
		switch mode {
		case "source":
			source = "proc_receive"
		case "id":
			id = "11"
		case "tuple":
			update.New = zeroOID
		case "epoch":
			epoch++
		case "readonly":
			st.Principal.WorkspaceReadOnly = true
		}
		if _, err := target.AuthorizeRefs(context.Background(), st, epoch, id, source, []receive.Update{update}); !errors.Is(err, gateway.ErrDenied) {
			t.Fatal(mode, err)
		}
	}
}

func TestRefWriteStream(t *testing.T) {
	key, err := hkdf.Key(sha256.New, []byte("fixture"), nil, "drive9:ags-session-signing-v1", 32)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		mode, method, body string
		want               int32
	}{
		{"delete", "DELETE", "", 204}, {"default", "DELETE", "", 422}, {"missing", "DELETE", "", 404}, {"archived", "PATCH", "[]", 403}, {"disabled", "POST", "{}", 403}, {"busy", "DELETE", "", 409}, {"denied", "POST", "{}", 404},
		{"syntax", "PATCH", "[]", 400}, {"bad name", "POST", "{}", 422}, {"delete body", "DELETE", "{}", 400}, {"readonly", "DELETE", "", 403},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			store, f := fixture(t, tc.mode)
			f.owner = &ownerRows{epoch: 7, owner: 9, user: 9, enabled: true, login: "owner-gs1", fullName: "owner-gs1/demo", repo: reservation{id: 10, op: "create:old", ready: true}}
			a, err := store.SmartAuthority()
			if err != nil {
				t.Fatal(err)
			}
			ep, err := (gateway.Transport{}).SmartEndpoints("fixture", a, "localhost:12345", func(ctx context.Context, op *gateway.Operation, s *gateway.Server, b pb.Drive9GitBackendClient) error {
				r, e := gateway.RESTSession(op.Start())
				if e != nil {
					return e
				}
				return a.writeRef(ctx, op, r, s, b)
			})
			if err != nil {
				t.Fatal(err)
			}
			defer ep.Listener.Stop()
			defer ep.Backend.Close()
			st := ownerStart()
			st.ProtocolVersion = 1
			st.Limits.MaxFrameBytes = 4096
			st.Limits.MaxInflightOps = 1
			st.Limits.MaxPushBytes = 1 << 20
			path := "/api/v3/repos/gs1/demo/git/refs"
			if tc.method != "POST" {
				path += "/heads/topic"
			}
			st.HttpRequest = &pb.HttpRequestMeta{Method: tc.method, Path: path, HasBody: tc.body != "", ContentLength: int64(len(tc.body))}
			st.Principal.WorkspaceReadOnly = tc.mode == "readonly"
			if tc.mode == "default" {
				f.owner.businessBranch = "refs/heads/topic"
			}
			w := &refStream{discoveryStream: signedStream(t, st, key, false), missing: tc.mode == "missing"}
			w.requestBody = tc.body
			if tc.mode == "busy" {
				w.bindError = "ERR_REPO_WRITE_BUSY"
			}
			if tc.mode == "denied" {
				w.bindError = "ERR_REPO_READ_REQUIRED"
			}
			if err := ep.Gateway.Handle(w); err != nil || w.status != tc.want || w.finished == st.Principal.WorkspaceReadOnly {
				t.Fatal(err, w.status, w.finished)
			}
			if w.published != (tc.mode == "delete") {
				t.Fatal("publication", tc.mode, w.published)
			}
			if !st.Principal.WorkspaceReadOnly && (w.binds != 1 || w.bind.Mode != pb.AccessMode_ACCESS_MODE_READ_WRITE) {
				t.Fatal(w.bind)
			}
		})
	}
}

type refStream struct {
	*discoveryStream
	missing, published bool
	data               string
}

func (w *refStream) Send(frame *pb.AGSFrame) error {
	q := frame.GetFsRequest()
	if q == nil {
		return w.discoveryStream.Send(frame)
	}
	resp := &pb.FsResponse{ReqSeq: q.ReqSeq, MutSeq: q.MutSeq}
	const ref = "refs/heads/topic"
	oid := strings.Repeat("2", 40)
	switch {
	case q.GetOpen() != nil:
		switch q.GetOpen().RelPath {
		case "HEAD":
			w.data = "ref: " + ref + "\n"
		case ref:
			w.data = oid + "\n"
		default:
			w.data = ""
		}
		if w.data == "" || w.missing && q.GetOpen().RelPath == ref {
			resp.Errno = int32(syscall.ENOENT)
		} else {
			resp.HandleId = 1
		}
	case q.GetReadAt() != nil:
		resp.Data = []byte(w.data)
		resp.Eof = true
	case q.GetClose() != nil:
	case q.GetStat() != nil:
		if q.GetStat().RelPath == "HEAD" || q.GetStat().RelPath == ref && !w.missing {
			resp.Attr = &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_FILE, Size: 41}
		} else {
			resp.Errno = int32(syscall.ENOENT)
		}
	case q.GetPublishRefs() != nil:
		p := q.GetPublishRefs()
		if w.published || !p.Atomic || p.Source != "go_commit" || len(p.Updates) != 1 {
			return gateway.ErrProtocol
		}
		u := p.Updates[0]
		if u.RefName != ref || u.NewOid != zeroOID || u.OldOid != oid || !u.AllowNonFf {
			return gateway.ErrProtocol
		}
		w.published = true
		resp.RefStatuses = []*pb.RefPublishStatus{{RefName: ref, Ok: true, CommittedOid: zeroOID}}
	default:
		return gateway.ErrProtocol
	}
	w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_FsResponse{FsResponse: resp}}
	return nil
}
