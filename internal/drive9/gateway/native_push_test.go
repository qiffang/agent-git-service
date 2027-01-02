package gateway

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

type denyUpdates struct{ policy }

func (denyUpdates) AuthorizeRefs(_ context.Context, _ *pb.SessionStart, _ uint64, _, _ string, u []receive.Update) (map[receive.Update]RefDecision, error) {
	return map[receive.Update]RefDecision{u[0]: RejectRef}, nil
}

func TestNativePushHTTP(t *testing.T) {
	packet := func(s string) string { return fmt.Sprintf("%04x%s", len(s)+4, s) }
	old, next, ref := strings.Repeat("1", 40), strings.Repeat("0", 40), "refs/heads/topic"
	line := old + " " + next + " " + ref
	body := packet(line+"\x00report-status-v2 delete-refs") + "0000"
	for _, name := range []string{"oversized snapshot", "snapshot cleanup", "busy", "busy cleanup", "stream", "empty EOF", "chunked", "cancel stream", "cancel chunked", "too large", "policy denied", "policy unknown", "denied", "no hook", "unconfirmed", "conflict", "exit", "cleanup", "oversize report", "incomplete"} {
		t.Run(name, func(t *testing.T) {
			oversized := name == "oversized snapshot" || name == "snapshot cleanup"
			pool := testNativePool()
			if oversized {
				pool = diskHTTPPool(t)
			}
			localDenial := name == "policy denied" || name == "policy unknown"
			cancelBody := name == "cancel stream" || name == "cancel chunked"
			chunked := name == "chunked" || name == "cancel chunked"
			inputRead := make(chan struct{})
			group := readGroup{}
			if name == "cleanup" || name == "busy cleanup" || name == "snapshot cleanup" {
				group.verify = io.ErrClosedPipe
			}
			limits := ReadLimits{UID: 1000, GID: 1000, IDBytes: 4096, TmpBytes: 1 << 20, BodyBytes: 1}

			publish := !cancelBody && name != "too large" && name != "no hook" && name != "unconfirmed" && name != "incomplete"
			success := name == "policy denied" || name == "empty EOF" || name == "stream" || name == "chunked" || name == "denied" || name == "no hook"
			status := "ok " + ref + "\n"
			if localDenial || name == "denied" || name == "no hook" || name == "conflict" {
				status = "ng " + ref + " denied\n"
			}
			runner := func(ctx context.Context, q native.CGI, _ *filepipe.Endpoint, l adapter.Launch, lim native.LaunchLimits, in, out *os.File, gate *receive.Gate) error {
				if name == "too large" || !q.Receive || q.Discovery || l.Writable != 1 || lim.FileDescriptors != 128 {
					t.Error("invalid launch")
					return ErrProtocol
				}
				if oversized {
					return native.ErrSnapshotTooLarge
				}
				hook := packet("version=1") + "0000" + packet(line) + "0000"
				if cancelBody {
					// All declared bytes have arrived, but the sender has not verified EOF.
					got := make([]byte, len(body))
					if _, err := io.ReadFull(in, got); err != nil || string(got) != body {
						return ErrProtocol
					}
					close(inputRead)
					return gate.Serve(ctx, strings.NewReader(hook), io.Discard)
				}
				if name == "incomplete" {
					c, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
					defer cancel()
					if err := gate.Serve(c, strings.NewReader(hook), io.Discard); err == nil {
						t.Error("early publication")
					}
					return io.ErrUnexpectedEOF
				}
				got, e := io.ReadAll(in)
				if e != nil || string(got) != body || (!chunked && q.Length != int64(len(body))) || (chunked && (q.Length != -1 || strings.Contains(strings.Join(q.Environment(), " "), "CONTENT_LENGTH="))) {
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
			s, w, auth, st := setup(t, func(ctx context.Context, op *Operation) error {
				var p RepositoryPolicy = policy{"repo"}
				if localDenial {
					p = denyUpdates{policy{"repo"}}
				}
				return op.pushHTTP(ctx, p, pool, group, limits, runner)
			})
			st.HttpRequest.Path = "/space/repo.git/git-receive-pack"
			st.HttpRequest.Headers = map[string]*pb.HeaderValues{"Content-Type": {Values: []string{"application/x-git-receive-pack-request"}}}
			st.HttpRequest.ContentLength = int64(len(body))
			if chunked || name == "too large" {
				st.HttpRequest.ContentLength = -1
			}
			if name == "incomplete" {
				st.HttpRequest.ContentLength++
			}
			st.Limits.MaxFrameBytes = 4096
			st.Limits.MaxPushBytes = 4096
			if name == "too large" {
				st.Limits.MaxPushBytes = int64(len(body) - 1)
			}
			st.PushIntent = &pb.FrozenPushIntent{ReportStatusV2: true, Refs: []*pb.ExpectedRefIntent{{RefName: ref, OldOid: old, NewOid: next}}}
			w.body(body, !oversized && !cancelBody && name != "incomplete" && name != "empty EOF")
			done := run(s, w)
			if name == "too large" {
				if <-done == nil {
					t.Fatal("exceeded MaxPushBytes")
				}
				return
			}
			if name == "busy" || name == "busy cleanup" {
				if w.next(t).GetBindRepo() == nil {
					t.Fatal("missing bind")
				}
				w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_BindRepoResponse{BindRepoResponse: &pb.BindRepoResponse{ReqSeq: 1, Slot: 1, ErrorCode: "ERR_REPO_WRITE_BUSY"}}}
				err := <-done
				if name == "busy cleanup" {
					if err == nil || len(w.out) != 0 {
						t.Fatal("cleanup failure", err)
					}
					return
				}
				if err != nil || w.next(t).GetHttpResponseHead().GetStatusCode() != 409 || !w.next(t).GetHttpResponseChunk().GetEof() || !w.next(t).GetFinish().GetCompleted() {
					t.Fatal("busy", err)
				}
				return
			}
			w.bindReply(t, 1)
			if oversized {
				err := <-done
				if name == "snapshot cleanup" {
					if err == nil || len(w.out) != 0 {
						t.Fatal("cleanup failure", err)
					}
				} else if err != nil || w.next(t).GetHttpResponseHead().GetStatusCode() != 413 || !w.next(t).GetHttpResponseChunk().GetEof() || !w.next(t).GetFinish().GetCompleted() {
					t.Fatal("snapshot rejection", err)
				}
				return
			}
			if name == "empty EOF" {
				w.body("", true)
			}
			if cancelBody {
				select {
				case <-inputRead:
				case err := <-done:
					t.Fatal("ended before receiving body", err)
				case <-w.ctx.Done():
					t.Fatal("runner did not receive body")
				}
			}
			if cancelBody {
				w.in <- &pb.ServerFrame{Payload: &pb.ServerFrame_Cancel{Cancel: &pb.RevokeOrCancel{Reason: "invalid_request_body"}}}
			}
			if publish {
				q := w.next(t).GetFsRequest()
				if q.GetPublishRefs().GetSource() != "proc_receive" || q.MutSeq != 1 {
					t.Fatal(q)
				}
				resp := &pb.FsResponse{ReqSeq: q.ReqSeq, MutSeq: q.MutSeq}
				updates := q.GetPublishRefs().Updates
				if localDenial {
					if len(updates) != 0 {
						t.Fatal(q)
					}
					if name == "policy unknown" {
						resp.ErrorCode = "ERR_COMMIT_UNKNOWN"
					}
				} else {
					if len(updates) != 1 || !updates[0].AllowNonFf {
						t.Fatal(q)
					}
					resp.RefStatuses = []*pb.RefPublishStatus{{RefName: ref, Ok: name != "denied", CommittedOid: next}}
				}
				w.reply(resp)
			}
			e := <-done
			// Admission, bind, publication and response head each require a fresh check.
			if name == "stream" && auth.checked.Load() != 4 {
				t.Fatal("unexpected checks", auth.checked.Load())
			}
			if cancelBody && (grpcstatus.Code(e) != codes.Aborted || w.ctx.Err() != nil) {
				t.Fatal("expected abort before deadline", e, w.ctx.Err())
			}
			if (e == nil) != success {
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
