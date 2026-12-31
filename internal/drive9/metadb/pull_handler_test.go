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
	if r.OpId == "old" && w.mode == "retry" {
		out.Outcome = pb.OperationOutcome_OPERATION_OUTCOME_ABORTED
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
		{"list", "GET", "", "", 200, 0}, {"denied", "GET", "", "", 404, 0}, {"pending", "GET", "", "", 503, 0}, {"detail", "GET", "/1", "", 200, 0}, {"missing", "GET", "/1", "", 404, 0},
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
			head := w.object(plumbing.CommitObject, "tree "+tree+"\nparent "+base+"\n\nhead")
			w.files["refs/heads/main"] = []byte(base + "\n")
			w.files["refs/heads/topic"] = []byte(head + "\n")
			if tc.mode != "missing" && tc.mode != "create" {
				p := pull{Number: 1, State: "open", Title: "test", Head: pullRef{"topic", head}, Base: pullRef{"main", base}}
				if tc.mode == "pending" || tc.mode == "retry" || tc.mode == "unknown" {
					p.pending, p.merge, p.head, p.base = "old", strings.Repeat("c", 40), head, base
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
			if err := ep.Gateway.Handle(w); err != nil || w.status != tc.want || !w.finished || w.publications != tc.pubs {
				t.Fatal(err, w.status, w.finished, w.publications, w.calls, string(w.body))
			}
			if w.binds != 1 || w.bind.RepoId != "10" || (w.bind.Mode == pb.AccessMode_ACCESS_MODE_READ_WRITE) != (tc.method != "GET") {
				t.Fatal(w.bind)
			}
			switch tc.mode {
			case "retry":
				if strings.Join(w.calls, ",") != "old,op" || f.owner.pr.pending != "op" {
					t.Fatal(w.calls, f.owner.pr)
				}
			case "unknown":
				if strings.Join(w.calls, ",") != "old" || f.owner.pr.pending != "old" {
					t.Fatal(w.calls, f.owner.pr)
				}
			default:
				if len(w.calls) > 0 {
					t.Fatal(w.calls)
				}
			}
			if f.owner.pr.Merged != (tc.mode == "ok") || tc.mode == "cas" && f.owner.pr.pending != "" {
				t.Fatal(f.owner.pr)
			}
		})
	}
}
