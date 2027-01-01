package metadb

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/hkdf"
	"crypto/sha256"
	"fmt"
	"strings"
	"syscall"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type pullWire struct {
	*discoveryStream
	pb.Drive9GitBackendClient
	files        map[string][]byte
	handles      map[uint64]string
	next         uint64
	calls        []string
	publications int
	mode         string
}

func (w *pullWire) object(typ plumbing.ObjectType, data string) string {
	sha := plumbing.ComputeHash(typ, []byte(data)).String()
	var buf bytes.Buffer
	z := zlib.NewWriter(&buf)
	fmt.Fprintf(z, "%s %d%c%s", typ, len(data), 0, data)
	z.Close()
	w.files["objects/"+sha[:2]+"/"+sha[2:]] = buf.Bytes()
	return sha
}

func (w *pullWire) QueryOperationResult(_ context.Context, r *pb.QueryOperationResultRequest, _ ...grpc.CallOption) (*pb.QueryOperationResultResponse, error) {
	w.calls = append(w.calls, r.OpId)
	out := &pb.QueryOperationResultResponse{Outcome: pb.OperationOutcome_OPERATION_OUTCOME_UNKNOWN}
	if strings.HasPrefix(w.mode, "expired-") {
		out.ErrorCode = "ERR_OPERATION_EXPIRED"
	}
	if r.OpId == "old" && (w.mode == "retry" || strings.HasSuffix(w.mode, "-aborted")) {
		out.Outcome = pb.OperationOutcome_OPERATION_OUTCOME_ABORTED
	}
	if r.OpId == "old" && strings.HasSuffix(w.mode, "-committed") || r.OpId == "op" && w.mode == "same-committed" {
		out.Outcome = pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED
		out.RefStatuses = []*pb.RefPublishStatus{{RefName: "refs/heads/main", Ok: true, CommittedOid: strings.Repeat("c", 40)}}
	}
	return out, nil
}

func (w *pullWire) Send(frame *pb.AGSFrame) error {
	q := frame.GetFsRequest()
	if q == nil {
		return w.discoveryStream.Send(frame)
	}
	res := &pb.FsResponse{ReqSeq: q.ReqSeq, MutSeq: q.MutSeq}
	switch {
	case q.GetOpen() != nil:
		o := q.GetOpen()
		if _, ok := w.files[o.RelPath]; !ok && !o.Create {
			res.Errno = int32(syscall.ENOENT)
		} else {
			w.next++
			w.handles[w.next] = o.RelPath
			res.HandleId = w.next
		}
	case q.GetReadAt() != nil:
		r := q.GetReadAt()
		res.Data = w.files[w.handles[r.HandleId]][r.Offset:]
		res.Eof = true
	case q.GetStat() != nil:
		name := q.GetStat().RelPath
		if data, ok := w.files[name]; ok {
			res.Attr = &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_FILE, Size: int64(len(data))}
		} else if name == "objects" || name == "objects/pack" || len(name) == 10 && strings.HasPrefix(name, "objects/") {
			res.Attr = &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_DIR}
		} else {
			res.Errno = int32(syscall.ENOENT)
		}
	case q.GetWriteAt() != nil:
		r := q.GetWriteAt()
		name := w.handles[r.HandleId]
		w.files[name] = append(w.files[name], r.Data...)
		res.BytesWritten = int64(len(r.Data))
	case q.GetClose() != nil, q.GetMkdir() != nil, q.GetFlush() != nil, q.GetFsync() != nil, q.GetReadDir() != nil:
	case q.GetRename() != nil:
		r := q.GetRename()
		w.files[r.NewRelPath] = w.files[r.OldRelPath]
	case q.GetPublishRefs() != nil:
		w.publications++
		p := q.GetPublishRefs()
		if p.Source != "merge" || !p.Atomic || len(p.Updates) != 1 || p.Updates[0].RefName != "refs/heads/main" || p.Updates[0].AllowNonFf {
			return gateway.ErrProtocol
		}
		if w.mode == "retry" {
			res.ErrorCode = "ERR_COMMIT_UNKNOWN"
		} else {
			res.RefStatuses = []*pb.RefPublishStatus{{RefName: "refs/heads/main", Ok: w.mode != "cas", CommittedOid: p.Updates[0].NewOid}}
		}
	default:
		return fmt.Errorf("unexpected op %T", q.Op)
	}
	w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_FsResponse{FsResponse: res}}
	return nil
}

func TestPullStream(t *testing.T) {
	key, err := hkdf.Key(sha256.New, []byte("fixture"), nil, "drive9:ags-session-signing-v1", 32)
	if err != nil {
		t.Fatal(err)
	}
	const create = `{"head":"topic","base":"main","title":"test"}`
	for _, tc := range []struct {
		mode, method, path, body string
		want                     int32
		pubs                     int
	}{
		{"list-query", "GET", "", "", 422, 0},
		{"disabled", "GET", "", "", 403, 0},
		{"archived", "GET", "", "", 200, 0},
		{"deleted-topic", "GET", "/1", "", 200, 0},
		{"closed-detail", "GET", "/1", "", 200, 0},
		{"detail-committed", "GET", "/1", "", 200, 0},
		{"detail-aborted", "GET", "/1", "", 200, 0},
		{"detail-unknown", "GET", "/1", "", 503, 0},
		{"create-committed", "POST", "", create, 201, 0},
		{"create-aborted", "POST", "", create, 422, 0},
		{"create-unknown", "POST", "", create, 503, 0},
		{"same-committed", "PUT", "/1/merge", "", 200, 0},
		{"merge-committed", "PUT", "/1/merge", "", 405, 0},
		{"closed", "PUT", "/1/merge", "", 405, 0},
		{"late epoch", "PUT", "/1/merge", "", 0, 0},
		{"cleanup failure", "PUT", "/1/merge", "", 503, 0},
		{"late disabled", "PUT", "/1/merge", "", 403, 0},
		{"archived-committed", "GET", "/1", "", 200, 0},
		{"archived-aborted", "GET", "/1", "", 200, 0},
		{"archived-write-committed", "PUT", "/1/merge", "", 403, 0},
		{"late archive", "PUT", "/1/merge", "", 403, 0},
		{"late signature", "PUT", "/1/merge", "", 405, 0},
		{"signature", "PUT", "/1/merge", "", 405, 0},
		{"same", "PUT", "/1/merge", "", 405, 0},
		{"noncommit", "PUT", "/1/merge", "", 405, 0},
		{"conflict", "PUT", "/1/merge", "", 405, 0},
		{"invalid", "PUT", "/1/merge", "{", 400, 0},
		{"unsupported", "PUT", "/1/merge", `{"sha":1}`, 422, 0},
		{"expired-long", "GET", "/1", "", 200, 0},
		{"expired-missing", "GET", "/1", "", 200, 0},
		{"expired-ancestor", "GET", "/1", "", 503, 0},
		{"expired-multiple", "GET", "/1", "", 200, 0},
		{"expired-in", "GET", "/1", "", 200, 0}, {"expired-out", "GET", "/1", "", 200, 0}, {"expired-error", "GET", "/1", "", 503, 0}, {"list", "GET", "", "", 200, 0}, {"denied", "GET", "", "", 404, 0}, {"pending", "GET", "", "", 200, 0}, {"detail", "GET", "/1", "", 200, 0}, {"missing", "GET", "/1", "", 404, 0},
		{"create", "POST", "", create, 201, 0}, {"duplicate", "POST", "", create, 422, 0}, {"cross", "POST", "", strings.Replace(create, "topic", "other:topic", 1), 422, 0}, {"readonly", "POST", "", create, 403, 0}, {"archived", "POST", "", create, 403, 0},
		{"ok", "PUT", "/1/merge", "", 200, 1}, {"cas", "PUT", "/1/merge", "{}", 405, 1}, {"retry", "PUT", "/1/merge", "", 503, 1}, {"unknown", "PUT", "/1/merge", "", 503, 0}, {"wrong", "PUT", "/1/merge", `{"sha":"` + strings.Repeat("a", 40) + `"}`, 409, 0},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			store, f := fixture(t, tc.mode)
			f.owner = &ownerRows{epoch: 7, owner: 9, user: 9, enabled: true, login: "owner-gs1", fullName: "owner-gs1/demo", repo: reservation{id: 10, op: "create:old", ready: true}}
			st := ownerStart()
			st.ProtocolVersion = 1
			st.Limits.MaxFrameBytes = 4096
			st.Limits.MaxInflightOps = 1
			st.Limits.MaxPushBytes = 1 << 20
			st.HttpRequest = &pb.HttpRequestMeta{Method: tc.method, Path: "/api/v3/repos/gs1/demo/pulls" + tc.path, HasBody: tc.body != "", ContentLength: int64(len(tc.body))}
			if tc.mode == "list-query" {
				st.HttpRequest.RawQuery = "before=0"
			}
			w := &pullWire{discoveryStream: signedStream(t, st, key, false), files: map[string][]byte{"HEAD": []byte("ref: refs/heads/main\n")}, handles: map[uint64]string{}, mode: tc.mode}
			w.requestBody = tc.body
			if tc.mode == "readonly" {
				w.bindError = "ERR_REPO_WRITE_REQUIRED"
			}
			if tc.mode == "denied" {
				w.bindError = "ERR_REPO_READ_REQUIRED"
			}
			tree := w.object(plumbing.TreeObject, "")
			base := w.object(plumbing.CommitObject, "tree "+tree+"\n\nbase")
			if tc.mode == "expired-long" {
				for range 4096 {
					base = w.object(plumbing.CommitObject, "tree "+tree+"\nparent "+base+"\n\nhistory")
				}
			}
			head := w.object(plumbing.CommitObject, "tree "+tree+"\nparent "+base+"\n\nhead")
			w.files["refs/heads/main"] = []byte(base + "\n")
			w.files["refs/heads/topic"] = []byte(head + "\n")
			if tc.mode != "missing" && tc.mode != "create" {
				p := pull{Number: 1, State: "open", Title: "test", Head: pullRef{"topic", head}, Base: pullRef{"main", base}}
				switch tc.mode {
				case "deleted-topic":
					delete(w.files, "refs/heads/topic")
				case "closed-detail", "closed":
					p.State = "closed"
					w.files["refs/heads/topic"] = w.files["refs/heads/main"]
				case "same":
					w.files["refs/heads/topic"] = w.files["refs/heads/main"]
				case "noncommit":
					w.files["refs/heads/topic"] = []byte(tree + "\n")
				case "conflict":
					for _, ref := range []string{"main", "topic"} {
						blob := w.object(plumbing.BlobObject, ref)
						hash := plumbing.NewHash(blob)
						tr := w.object(plumbing.TreeObject, "100644 a\x00"+string(hash[:]))
						w.files["refs/heads/"+ref] = []byte(w.object(plumbing.CommitObject, "tree "+tr+"\nparent "+base+"\n\n"+ref) + "\n")
					}
				}
				if strings.HasSuffix(tc.mode, "-committed") || strings.HasSuffix(tc.mode, "-aborted") || strings.HasSuffix(tc.mode, "-unknown") || tc.mode == "pending" || tc.mode == "retry" || tc.mode == "unknown" {
					p.pending, p.merge, p.head, p.base = "old", strings.Repeat("c", 40), head, base
				}
				if strings.HasPrefix(tc.mode, "expired-") {
					p.pending, p.merge, p.head, p.base = "old", head, head, base
					switch tc.mode {
					case "expired-long":
						p.merge = w.object(plumbing.CommitObject, "tree "+tree+"\nparent "+base+"\nparent "+head+"\n\nunpublished")
					case "expired-missing":
						p.merge = strings.Repeat("d", 40)
					case "expired-ancestor":
						p.merge = w.object(plumbing.CommitObject, "tree "+tree+"\nparent "+strings.Repeat("d", 40)+"\n\nmerge")
					case "expired-multiple":
						side := w.object(plumbing.CommitObject, "tree "+tree+"\nparent "+base+"\n\nside")
						parents := "tree " + tree + "\nparent " + head + "\nparent " + side + "\n\n"
						p.merge = w.object(plumbing.CommitObject, parents+"pending")
						w.files["refs/heads/main"] = []byte(w.object(plumbing.CommitObject, parents+"current") + "\n")
					case "expired-in":
						w.files["refs/heads/main"] = []byte(w.object(plumbing.CommitObject, "tree "+tree+"\nparent "+head+"\n\nnew") + "\n")
					}
					if tc.mode == "expired-error" {
						delete(w.files, "objects/"+base[:2]+"/"+base[2:])
					}
				}
				if tc.mode == "same-committed" {
					p.pending = "op"
				}
				f.owner.pr = p
			}
			a, err := store.SmartAuthority()
			if err != nil {
				t.Fatal(err)
			}
			ep, err := (gateway.Transport{}).SmartEndpoints("fixture", a, "localhost:12345", func(ctx context.Context, op *gateway.Operation, s *gateway.Server, _ pb.Drive9GitBackendClient) error {
				r, e := gateway.RESTSession(op.Start())
				if e != nil {
					return e
				}
				return a.servePull(ctx, op, r, s, w)
			})
			if err != nil {
				t.Fatal(err)
			}
			defer ep.Listener.Stop()
			defer ep.Backend.Close()
			err = ep.Gateway.Handle(w)
			if tc.mode == "late epoch" {
				if status.Code(err) != codes.Aborted || w.status != 0 || w.finished || w.publications != 0 || len(w.calls) != 0 || f.owner.pr.pending != "" {
					t.Fatal(err, w.status, w.calls, f.owner.pr)
				}
				return
			}
			if err != nil || w.status != tc.want || !w.finished || w.publications != tc.pubs {
				t.Fatal(err, w.status, w.finished, w.publications, w.calls, string(w.body))
			}
			if w.binds != 1 || w.bind.RepoId != "10" || (w.bind.Mode == pb.AccessMode_ACCESS_MODE_READ_WRITE) != (tc.method != "GET") {
				t.Fatal(w.bind)
			}
			switch tc.mode {
			case "archived-write-committed":
				if len(w.calls) != 0 || f.owner.pr.pending != "old" {
					t.Fatal(w.calls, f.owner.pr)
				}
			case "cleanup failure":
				if len(w.calls) != 0 || f.owner.pr.pending != "op" {
					t.Fatal(w.calls, f.owner.pr)
				}
			case "same-committed":
				if strings.Join(w.calls, ",") != "op" || f.owner.pr.pending != "" {
					t.Fatal(w.calls, f.owner.pr)
				}
			case "retry":
				if strings.Join(w.calls, ",") != "old,op" || f.owner.pr.pending != "op" {
					t.Fatal(w.calls, f.owner.pr)
				}
			case "expired-long", "expired-missing", "expired-multiple", "expired-in", "expired-out", "archived-committed", "archived-aborted", "detail-committed", "detail-aborted", "merge-committed", "create-committed", "create-aborted":
				if strings.Join(w.calls, ",") != "old" || f.owner.pr.pending != "" {
					t.Fatal(w.calls, f.owner.pr)
				}
			case "deleted-topic", "closed-detail":
				if !strings.Contains(string(w.body), head) {
					t.Fatal(string(w.body))
				}
			case "expired-ancestor", "expired-error", "unknown", "create-unknown", "detail-unknown":
				if strings.Join(w.calls, ",") != "old" || f.owner.pr.pending != "old" {
					t.Fatal(w.calls, f.owner.pr)
				}
			default:
				if len(w.calls) > 0 {
					t.Fatal(w.calls)
				}
			}
			if f.owner.pr.Merged != (tc.mode == "expired-in" || tc.mode == "archived-committed" || tc.mode == "ok" || tc.mode == "same-committed" || tc.mode == "detail-committed" || tc.mode == "merge-committed") || (tc.mode == "late disabled" || tc.mode == "late archive" || tc.mode == "cas" || tc.mode == "late signature") && f.owner.pr.pending != "" {
				t.Fatal(f.owner.pr)
			}
		})
	}
}

func TestClearUnsent(t *testing.T) {
	for _, mode := range []string{"revoked", "deleted merge", "generation", "foreign", "closed", "op", "merge", "head", "base", resolveMerge} {
		t.Run(mode, func(t *testing.T) {
			s, f := fixture(t, mode)
			st := ownerStart()
			st.Limits.DeadlineUnixMs = 1
			p := pull{Number: 1, State: "open", Title: "test", Head: pullRef{"topic", strings.Repeat("b", 40)}, Base: pullRef{"main", strings.Repeat("c", 40)}, pending: st.OpId, merge: strings.Repeat("a", 40), head: strings.Repeat("b", 40), base: strings.Repeat("c", 40)}
			req := pullRequest{store: s, st: st, epoch: 7, readTarget: readTarget{id: 10}, route: gateway.RESTRequest{Number: 1}, staged: p}
			switch mode {
			case "generation":
				st.Scope.FsGeneration++
			case "foreign":
				st.OpId = "other"
			case "closed":
				p.State = "closed"
			case "op":
				p.pending = "other"
			case "merge":
				p.merge = p.base
			case "head":
				p.head = p.base
			case "base":
				p.base = p.head
			}
			f.owner = &ownerRows{epoch: 8, pr: p}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			err := req.clearUnsent(ctx)
			if mode == "revoked" {
				p.pending, p.merge, p.head, p.base = "", "", "", ""
			}
			if (err == nil) != (mode == "revoked" || mode == "op") || f.owner.pr != p {
				t.Fatal(err, f.owner.pr)
			}
		})
	}
}

func TestPullTransactionExpired(t *testing.T) {
	s, f := fixture(t, "expired")
	st := ownerStart()
	st.Limits.DeadlineUnixMs = 1
	f.owner = &ownerRows{epoch: 7}
	req := pullRequest{store: s, st: st, epoch: 7}
	err := req.transaction(t.Context(), func(context.Context, policyRead) error { t.Fatal("expired"); return nil })
	if refStatus(err) != 503 {
		t.Fatal(err)
	}
}
