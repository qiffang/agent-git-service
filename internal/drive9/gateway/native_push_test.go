package gateway

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

func TestNativePushHTTP(t *testing.T) {
	packet := func(s string) string { return fmt.Sprintf("%04x%s", len(s)+4, s) }
	old, next, ref := strings.Repeat("1", 40), strings.Repeat("0", 40), "refs/heads/topic"
	line := old + " " + next + " " + ref
	body := packet(line+"\x00report-status-v2 delete-refs") + "0000"
	for _, name := range []string{"stream", "buffer", "too large", "denied", "no hook", "unconfirmed", "conflict", "exit", "cleanup", "oversize report", "incomplete"} {
		t.Run(name, func(t *testing.T) {
			group := readGroup{}
			if name == "cleanup" {
				group.verify = io.ErrClosedPipe
			}
			limits := ReadLimits{UID: 1000, GID: 1000, IDBytes: 4096, TmpBytes: 1 << 20, BodyBytes: 1}
			if name == "buffer" {
				limits.BodyBytes = int64(len(body))
			}
			publish := name != "too large" && name != "no hook" && name != "unconfirmed" && name != "incomplete"
			success := name == "stream" || name == "buffer" || name == "denied" || name == "no hook"
			status := "ok " + ref + "\n"
			if name == "denied" || name == "no hook" || name == "conflict" {
				status = "ng " + ref + " denied\n"
			}
			runner := func(ctx context.Context, q native.CGI, _ *filepipe.Endpoint, l adapter.Launch, _ uint64, in, out *os.File, gate *receive.Gate) error {
				if name == "too large" || !q.Receive || q.Discovery || l.Writable != 1 {
					t.Error("invalid launch")
					return ErrProtocol
				}
				hook := packet("version=1") + "0000" + packet(line) + "0000"
				if name == "incomplete" {
					c, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
					defer cancel()
					if err := gate.Serve(c, strings.NewReader(hook), io.Discard); err == nil {
						t.Error("early publication")
					}
					return io.ErrUnexpectedEOF
				}
				got, e := io.ReadAll(in)
				if e != nil || string(got) != body || q.Length != int64(len(body)) {
					t.Error("input", e)
					return ErrProtocol
				}
				if publish {
					if e = gate.Serve(ctx, strings.NewReader(hook), io.Discard); e != nil {
						return e
					}
				}
				if name == "oversize report" {
					_, e = out.Write(make([]byte, (2<<20)+8193))
					return e
				}
				_, e = io.WriteString(out, "Content-Type: application/x-git-receive-pack-result\r\n\r\n"+packet("unpack ok\n")+packet(status)+"0000")
				if name == "exit" {
					return io.ErrUnexpectedEOF
				}
				return e
			}
			s, w, _, st := setup(t, func(ctx context.Context, op *Operation) error {
				return op.pushHTTP(ctx, policy{"repo"}, native.NewPool(), group, limits, runner)
			})
			st.HttpRequest.Path = "/space/repo.git/git-receive-pack"
			st.HttpRequest.Headers = map[string]*pb.HeaderValues{"Content-Type": {Values: []string{"application/x-git-receive-pack-request"}}}
			st.HttpRequest.ContentLength = int64(len(body))
			if name == "buffer" || name == "too large" {
				st.HttpRequest.ContentLength = -1
			}
			if name == "incomplete" {
				st.HttpRequest.ContentLength++
			}
			st.Limits.MaxFrameBytes = 4096
			st.Limits.MaxPushBytes = 4096
			st.PushIntent = &pb.FrozenPushIntent{ReportStatusV2: true, Refs: []*pb.ExpectedRefIntent{{RefName: ref, OldOid: old, NewOid: next}}}
			w.body(body, name != "incomplete")
			done := run(s, w)
			w.bindReply(t, 1)
			if publish {
				q := w.next(t).GetFsRequest()
				if q.GetPublishRefs().GetSource() != "proc_receive" || q.MutSeq != 1 {
					t.Fatal(q)
				}
				w.reply(&pb.FsResponse{ReqSeq: q.ReqSeq, MutSeq: q.MutSeq, RefStatuses: []*pb.RefPublishStatus{{RefName: ref, Ok: name != "denied", CommittedOid: next}}})
			}
			if e := <-done; (e == nil) != success {
				t.Fatal(e)
			}
			if success {
				if w.next(t).GetHttpResponseHead().GetStatusCode() != 200 {
					t.Fatal("response")
				}
				ch := w.next(t).GetHttpResponseChunk()
				if !ch.GetEof() || !strings.Contains(string(ch.Data), status) || !w.next(t).GetFinish().GetCompleted() {
					t.Fatal("status")
				}
			}
			for len(w.out) > 0 {
				f := <-w.out
				if f.GetHttpBodyCredit() == nil {
					t.Fatal("unexpected frame", f)
				}
			}
		})
	}
}
