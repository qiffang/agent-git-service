package gateway

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/format/packfile"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp"
	"github.com/go-git/go-git/v5/storage/memory"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

func similarBlobs(t *testing.T) (*memory.Storage, []plumbing.Hash) {
	t.Helper()
	s := memory.NewStorage()
	var ids []plumbing.Hash
	for _, c := range []byte{'a', 'b'} {
		b := append(bytes.Repeat([]byte("abcd"), 8192), c)
		o := s.NewEncodedObject()
		o.SetType(plumbing.BlobObject)
		o.SetSize(int64(len(b)))
		w, err := o.Writer()
		if err != nil {
			t.Fatal(err)
		}
		if _, err = w.Write(b); err != nil {
			t.Fatal(err)
		}
		if err = w.Close(); err != nil {
			t.Fatal(err)
		}
		h, err := s.SetEncodedObject(o)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, h)
	}
	return s, ids
}

func TestCheckPortablePack(t *testing.T) {
	s, ids := similarBlobs(t)
	for _, window := range []uint{0, 10} {
		var buf bytes.Buffer
		if _, err := packfile.NewEncoder(&buf, s, false).Encode(ids, window); err != nil {
			t.Fatal(err)
		}
		pack := buf.Bytes()
		if err := checkPack(t.Context(), pack, 1<<20); err != nil {
			t.Fatal(err)
		}
		if checkPack(t.Context(), pack, 65536) == nil {
			t.Fatal("expanded byte budget")
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if checkPack(ctx, pack, 1<<20) != context.Canceled {
			t.Fatal("cancel")
		}
		for _, b := range [][]byte{nil, pack[:12], pack[:len(pack)-20], pack[:len(pack)-1], append(bytes.Clone(pack), 0)} {
			if checkPack(t.Context(), b, 1<<20) == nil {
				t.Fatal("bad pack", len(b))
			}
		}
	}
}

func TestUploadObjects(t *testing.T) {
	s := memory.NewStorage()
	req := packp.NewUploadPackRequest()
	req.Wants = []plumbing.Hash{{1}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := uploadObjects(ctx, s, req, 1, true); err != context.Canceled {
		t.Fatal("cancel", err)
	}
	if _, _, err := uploadObjects(t.Context(), s, req, 1, true); err != plumbing.ErrObjectNotFound {
		t.Fatal("absent", err)
	}
	commit := object.Commit{ParentHashes: req.Wants, TreeHash: plumbing.Hash{2}}
	obj := s.NewEncodedObject()
	if err := commit.Encode(obj); err != nil {
		t.Fatal(err)
	}
	tip, err := s.SetEncodedObject(obj)
	if err != nil {
		t.Fatal(err)
	}
	req.Wants = []plumbing.Hash{tip}
	if ids, res, err := uploadObjects(t.Context(), s, req, 1, false); err != nil || len(ids) != 0 || len(res.Shallows) != 1 || res.Shallows[0] != tip {
		t.Fatal("boundary", res, err)
	}
	if _, _, err := uploadObjects(t.Context(), s, req, 1, true); err == nil {
		t.Fatal("missing tree")
	}
	if _, _, err := uploadObjects(t.Context(), s, req, 2, false); err == nil {
		t.Fatal("missing parent")
	}
}

func TestGoPushPublication(t *testing.T) {
	packet := func(s string) string { return fmt.Sprintf("%04x%s", len(s)+4, s) }
	const ref = "refs/heads/topic"
	old, next := strings.Repeat("1", 40), strings.Repeat("0", 40)
	for _, tc := range []string{"ok", "wrong intent", "trailing bytes", "busy", "bad receipt", "denied"} {
		t.Run(tc, func(t *testing.T) {
			s, w, _, st := setup(t, func(ctx context.Context, op *Operation) error {
				limits := ReadLimits{UID: 1000, GID: 1000, IDBytes: 4096, TmpBytes: 1 << 20, BodyBytes: 4096}
				return op.GoHTTP(ctx, policy{"repo"}, testNativePool(), readGroup{}, limits, func(context.Context) (io.Closer, error) {
					t.Error("push opened read binding")
					return nil, ErrProtocol
				})
			})
			body := packet(old+" "+next+" "+ref+"\x00report-status delete-refs") + "0000"
			if tc == "trailing bytes" {
				body += "x"
			}
			st.HttpRequest.Path = "/space/repo.git/git-receive-pack"
			st.HttpRequest.Headers = map[string]*pb.HeaderValues{"Content-Type": {Values: []string{"application/x-git-receive-pack-request"}}}
			st.HttpRequest.ContentLength = int64(len(body))
			st.Limits.MaxFrameBytes = 4096
			st.Limits.MaxPushBytes = 4096
			st.PushIntent = &pb.FrozenPushIntent{Refs: []*pb.ExpectedRefIntent{{RefName: ref, OldOid: old, NewOid: next}}}
			if tc == "wrong intent" {
				st.PushIntent.Atomic = true
			}
			w.body(body, true)
			done := run(s, w)
			if tc == "busy" {
				if w.next(t).GetBindRepo() == nil {
					t.Fatal("missing bind")
				}
				w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_BindRepoResponse{BindRepoResponse: &pb.BindRepoResponse{ReqSeq: 1, Slot: 1, ErrorCode: "ERR_REPO_WRITE_BUSY"}}}
				if err := <-done; err != nil || w.next(t).GetHttpResponseHead().GetStatusCode() != 409 {
					t.Fatal("busy", err)
				}
				return
			}
			if tc != "wrong intent" {
				w.bindReply(t, 1)
			}
			if tc == "wrong intent" || tc == "trailing bytes" {
				if <-done == nil {
					t.Fatal("accepted malformed push")
				}
				return
			}
			q := w.next(t).GetFsRequest()
			pub := q.GetPublishRefs()
			if pub.GetSource() != "proc_receive" || len(pub.Updates) != 1 || pub.Updates[0].RefName != ref {
				t.Fatal("unexpected publish", q)
			}
			receipt := &pb.RefPublishStatus{RefName: ref, Ok: tc != "denied", CommittedOid: next}
			if tc == "bad receipt" {
				receipt.CommittedOid = old
			}
			w.reply(&pb.FsResponse{ReqSeq: q.ReqSeq, MutSeq: q.MutSeq, RefStatuses: []*pb.RefPublishStatus{receipt}})
			err := <-done
			if tc == "bad receipt" {
				if err == nil {
					t.Fatal("accepted mismatched committed OID")
				}
				return
			}
			if err != nil || w.next(t).GetHttpResponseHead().GetStatusCode() != 200 {
				t.Fatal("response", err)
			}
			want := "ok " + ref + "\n"
			if tc == "denied" {
				want = "ng " + ref + " denied\n"
			}
			if string(w.next(t).GetHttpResponseChunk().Data) != packet("unpack ok\n")+packet(want)+"0000" || !w.next(t).GetHttpResponseChunk().GetEof() || !w.next(t).GetFinish().GetCompleted() {
				t.Fatal("report")
			}
		})
	}
}

func TestGoShallowMerge(t *testing.T) {
	store := memory.NewStorage()
	tree := store.NewEncodedObject()
	if err := (&object.Tree{}).Encode(tree); err != nil {
		t.Fatal(err)
	}
	root, err := store.SetEncodedObject(tree)
	if err != nil {
		t.Fatal(err)
	}
	commit := func(msg string, parents ...plumbing.Hash) plumbing.Hash {
		o := store.NewEncodedObject()
		if err := (&object.Commit{TreeHash: root, Message: msg, ParentHashes: parents}).Encode(o); err != nil {
			t.Fatal(err)
		}
		h, err := store.SetEncodedObject(o)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	base := commit("base")
	a, b := commit("a", base), commit("b", base)
	tip := commit("merge", a, b)
	req := packp.NewUploadPackRequest()
	req.Wants = []plumbing.Hash{tip}
	ids, u, err := uploadObjects(t.Context(), store, req, 2, true)
	if err != nil || !slices.Equal(ids, []plumbing.Hash{tip, a, b, root}) || !slices.Equal(u.Shallows, []plumbing.Hash{a, b}) {
		t.Fatal(ids, u, err)
	}
	req.Shallows = u.Shallows
	req.Haves = []plumbing.Hash{tip}
	ids, u, err = uploadObjects(t.Context(), store, req, 3, true)
	if err != nil || len(ids) != 5 || !slices.Contains(ids, base) || len(u.Shallows) != 0 || !slices.Equal(u.Unshallows, req.Shallows) {
		t.Fatal(ids, u, err)
	}
}
