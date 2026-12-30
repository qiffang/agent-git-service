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
	if q := frame.GetBindRepo(); q != nil {
		w.bind = q
		if w.drop {
			w.in <- nil
			return nil
		}
		w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_BindRepoResponse{BindRepoResponse: &pb.BindRepoResponse{Slot: q.Slot, ReqSeq: q.ReqSeq, WriteGeneration: 1, ReadSnapshotGen: 1, RootAttr: &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_DIR, LocalNodeId: "root"}}}}
	}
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
		stamp := strconv.FormatInt(time.Now().UnixMilli(), 10)
		nonce := strings.Repeat(id, 32)
		binding := st.SessionId + "|t|ws|3"
		mac := hmac.New(sha256.New, key)
		io.WriteString(mac, stamp+"|"+nonce+"|"+binding)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("x-drive9-ags-timestamp", stamp, "x-drive9-ags-nonce", nonce, "x-drive9-ags-binding", binding, "x-drive9-ags-signature", hex.EncodeToString(mac.Sum(nil))))
		w := &discoveryStream{ctx: ctx, in: make(chan *pb.ServerFrame, 1), drop: id == "a"}
		w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_Start{Start: st}}
		e := s.Handle(w)
		cancel()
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
