package metadb

import (
	"context"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type discoveryStream struct {
	grpc.ServerStream
	requestBody    string
	bindError      string
	binds          int
	status         int32
	body           []byte
	ctx            context.Context
	in             chan *pb.ServerFrame
	bind           *pb.BindRepoRequest
	drop, finished bool
}

func (w *discoveryStream) Context() context.Context { return w.ctx }
func (w *discoveryStream) Recv() (*pb.ServerFrame, error) {
	select {
	case frame := <-w.in:
		if frame == nil {
			return nil, io.EOF
		}
		return frame, nil
	case <-w.ctx.Done():
		return nil, w.ctx.Err()
	}
}
func (w *discoveryStream) Send(frame *pb.AGSFrame) error {
	if frame.GetHttpBodyCredit() != nil && w.requestBody != "" {
		w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_HttpBody{HttpBody: &pb.HttpBodyChunk{Data: []byte(w.requestBody), Eof: true}}}
		w.requestBody = ""
	}
	if q := frame.GetBindRepo(); q != nil {
		w.bind = q
		w.binds++
		if w.drop {
			w.in <- nil
			return nil
		}
		if w.bindError != "" {
			w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_BindRepoResponse{BindRepoResponse: &pb.BindRepoResponse{Slot: q.Slot, ReqSeq: q.ReqSeq, ErrorCode: w.bindError}}}
			return nil
		}
		w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_BindRepoResponse{BindRepoResponse: &pb.BindRepoResponse{Slot: q.Slot, ReqSeq: q.ReqSeq, WriteGeneration: 1, ReadSnapshotGen: 1, RootAttr: &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_DIR, LocalNodeId: "root"}}}}
	}
	if h := frame.GetHttpResponseHead(); h != nil {
		w.status = h.StatusCode
	}
	if r := frame.GetRejected(); r != nil {
		w.status = r.HttpStatus
	}
	w.body = append(w.body, frame.GetHttpResponseChunk().GetData()...)
	w.finished = frame.GetFinish().GetCompleted()
	return nil
}

func TestOwnerCreationAfterLostBind(t *testing.T) {
	store, f := fixture(t, "")
	f.owner = &ownerRows{epoch: 7, next: 9, repoNext: 11}
	a, _ := store.WithPolicy(&enrollmentPolicy{fake: f})
	b := &creationBackend{t: t, expected: "create:a", outcome: pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED}
	var s *gateway.Server
	var err error
	s, err = gateway.New("fixture", a, func(ctx context.Context, op *gateway.Operation) error {
		repo, e := a.openSmartRead(ctx, op, s, b)
		if e != nil {
			return e
		}
		if e = repo.Close(); e != nil {
			return e
		}
		if e = op.Respond(200, nil); e != nil {
			return e
		}
		return op.WriteBody(nil, true)
	})
	if err != nil {
		t.Fatal(err)
	}
	key, err := hkdf.Key(sha256.New, []byte("fixture"), nil, "drive9:ags-session-signing-v1", 32)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "d", "e", "b", "c", "f", "0"} {
		st := ownerStart()
		if id == "d" || id == "f" {
			st.HttpRequest.RawQuery = "service=git-upload-pack"
		}
		if id == "e" || id == "0" {
			st.Principal.AllowedActions = []string{"read", "write"}
		}
		st.ProtocolVersion = 1
		st.SessionId = strings.Repeat(id, 64)
		st.OpId = id
		st.Limits.MaxFrameBytes = 4096
		st.Limits.MaxInflightOps = 1
		w := signedStream(t, st, key, id == "a")
		e := s.Handle(w)

		if id == "d" || id == "e" {
			// Neither clone discovery nor a writer lacking create permission may
			// consume the pending creation or look up its result.
			if e == nil || w.finished || w.bind != nil || b.calls != 0 || f.owner.repo.ready || f.owner.repoNext != 12 {
				t.Fatal(id, e, w.bind, f.owner, b.calls)
			}
			continue
		}
		expectedQueries := 1
		if w.drop {
			expectedQueries = 0
		}
		if (e != nil) != w.drop || w.finished == w.drop || f.owner.repoNext != 12 || f.owner.repo.ready == w.drop || w.bind.GetRepoId() != "11" || w.bind.CreateIfMissing != w.drop || b.calls != expectedQueries {
			t.Fatal(id, e, w.bind, f.owner, b.calls)
		}
		if w.drop && w.bind.OpId != "create:a" || !w.drop && (w.bind.OpId != id || w.bind.Mode != pb.AccessMode_ACCESS_MODE_READ_ONLY) {
			t.Fatal(w.bind)
		}
	}
}

func signedStream(t *testing.T, st *pb.SessionStart, key []byte, drop bool) *discoveryStream {
	t.Helper()
	stamp := strconv.FormatInt(time.Now().UnixMilli(), 10)
	nonce := st.SessionId[:32]
	binding := st.SessionId + "|t|ws|3"
	mac := hmac.New(sha256.New, key)
	io.WriteString(mac, stamp+"|"+nonce+"|"+binding)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	t.Cleanup(cancel)
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("x-drive9-ags-timestamp", stamp, "x-drive9-ags-nonce", nonce, "x-drive9-ags-binding", binding, "x-drive9-ags-signature", hex.EncodeToString(mac.Sum(nil))))
	w := &discoveryStream{ctx: ctx, in: make(chan *pb.ServerFrame, 1), drop: drop}
	w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_Start{Start: st}}

	return w
}

func TestRESTSignedRead(t *testing.T) {
	key, err := hkdf.Key(sha256.New, []byte("fixture"), nil, "drive9:ags-session-signing-v1", 32)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		status int32
		binds  int
	}{
		{"ERR_REPO_NOT_FOUND", 200, 1}, {"ERR_REPO_READ_REQUIRED", 200, 1}, {"ERR_AUTH_EPOCH_MISMATCH", 403, 1},
		{"list key", 200, 1}, {"list lineage", 200, 1}, {"list", 200, 0}, {"list scoped", 200, 1}, {"list missing read", 403, 0}, {"list key no scope", 501, 0}, {"list cursor", 200, 1}, {"list invalid", 422, 0}, {"list empty", 200, 0},
		{"ok", 200, 1}, {"wrong owner", 404, 0}, {"pending", 404, 0}, {"scope", 404, 0}, {"missing read", 404, 0}, {"disabled", 403, 1}, {"unsupported", 501, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, f, st, _ := creationSetup(t)
			f.owner.repo = reservation{id: 10, op: "create:old", ready: tc.name != "pending"}
			f.fail = tc.name
			a, err := d.a.Store.SmartAuthority()
			if err != nil {
				t.Fatal(err)
			}
			ep, err := (gateway.Transport{}).SmartEndpoints("fixture", a, "localhost:12345", func(ctx context.Context, op *gateway.Operation, _ *gateway.Server, _ pb.Drive9GitBackendClient) error {
				r, err := gateway.RESTRead(op.Start())
				if err != nil {
					return err
				}
				return a.readREST(ctx, op, r)
			})
			if err != nil {
				t.Fatal(err)
			}
			defer ep.Listener.Stop()
			defer ep.Backend.Close()
			st.ProtocolVersion = 1
			st.SessionId = strings.Repeat("b", 64)
			st.OpId = "b"
			st.Limits.MaxFrameBytes = 4096
			st.Limits.MaxInflightOps = 1
			st.HttpRequest = &pb.HttpRequestMeta{Method: "GET", Path: "/api/v3/repos/gs1/demo", PublicBaseUrl: "https://host/git/gs1"}
			switch tc.name {
			case "ERR_REPO_NOT_FOUND", "ERR_REPO_READ_REQUIRED", "ERR_AUTH_EPOCH_MISMATCH", "list key", "list lineage", "list", "list scoped", "list missing read", "list key no scope", "list cursor", "list invalid", "list empty":
				st.HttpRequest.Path = "/api/v3/user/repos"
				switch tc.name {
				case "list key", "list lineage":
					p := st.Principal
					p.SubjectType, p.SubjectId = "credential_lineage", "iam:actor"
					if tc.name == "list key" {
						p.SubjectType, p.ApiKeyId, p.SubjectId = "scoped_api_key", "k", "drive9_apikey:k"
					}
					f.owner.user = 0
					f.owner.login = ""
					f.owner.subjectType, f.owner.subjectID = p.SubjectType, p.SubjectId
				case "list":
					st.Principal.ScopedRepoName = ""
				case "list missing read":
					st.Principal.AllowedActions = nil
				case "list key no scope":
					st.Principal.ScopedRepoName = ""
					st.Principal.SubjectType = "scoped_api_key"
					st.Principal.ApiKeyId = "k"
					st.Principal.SubjectId = "drive9_apikey:k"
				case "list cursor":
					st.HttpRequest.RawQuery = "after=demo"
				case "list invalid":
					st.HttpRequest.RawQuery = "page=2"
				case "list empty":
					f.owner = &ownerRows{epoch: 7, next: 9}
				}
			case "wrong owner":
				st.HttpRequest.Path = "/api/v3/repos/other/demo"
			case "scope":
				st.Principal.ScopedRepoName = "other"
			case "missing read":
				st.Principal.AllowedActions = nil
			case "unsupported":
				st.HttpRequest.Path += "/issues"
			}
			w := signedStream(t, st, key, false)
			if strings.HasPrefix(tc.name, "ERR_") {
				w.bindError = tc.name
			}
			if err := ep.Gateway.Handle(w); err != nil || w.status != tc.status || w.binds != tc.binds {
				t.Fatal(err, w.status, w.binds)
			}
			if tc.binds == 1 && (!w.finished || w.bind.Mode != pb.AccessMode_ACCESS_MODE_READ_ONLY || w.bind.RepoId != "10" || w.bind.Slot != 1) {
				t.Fatal(w.bind, w.finished)
			}
			if tc.name == "ERR_REPO_READ_REQUIRED" || tc.name == "ERR_REPO_NOT_FOUND" || tc.name == "list cursor" || tc.name == "list empty" {
				if string(w.body) != "[]" || !w.finished {
					t.Fatal(string(w.body))
				}
				return
			}
			if tc.status == 200 && !strings.Contains(string(w.body), `"clone_url":"https://host/git/gs1/demo.git"`) {
				t.Fatal(string(w.body))
			}
		})
	}
}
