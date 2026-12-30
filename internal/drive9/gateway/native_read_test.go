package gateway

import (
	"context"
	"errors"
	"io"
	"os"
	"testing"
	"time"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
)

type readGroup struct{ verify error }

func (readGroup) Start(context.Context) error { return nil }
func (readGroup) StopProcesses() error        { return nil }
func (readGroup) StopFilesystem() error       { return nil }
func (readGroup) ClosePipes() error           { return nil }
func (g readGroup) Verify() error             { return g.verify }

func TestNativeReadHTTP(t *testing.T) {
	for _, name := range []string{"discovery", "upload", "writable", "receive", "overflow", "declared", "stalled", "bad CGI", "exit", "cleanup"} {
		t.Run(name, func(t *testing.T) {
			st := discovery()
			st.Limits = &pb.SessionLimits{MaxPushBytes: 128}
			w := &wire{ctx: t.Context(), out: make(chan *pb.AGSFrame, 8)}
			op := cgiOperation(t, st, w)
			m := op.mux
			m.bound[1] = &repository{m: m, writable: name == "writable"}
			m.eof = true
			want := ""
			kind := "git-receive-pack-advertisement"
			if name != "discovery" {
				want = "0000"
				kind = "git-upload-pack-result"
				st.HttpRequest = &pb.HttpRequestMeta{Method: "POST", Path: "/gs1/demo.git/git-upload-pack", ContentLength: -1, HasBody: true, Headers: map[string]*pb.HeaderValues{"Content-Type": {Values: []string{"application/x-git-upload-pack-request"}}}}
				if name == "receive" {
					st.HttpRequest.Path = "/gs1/demo.git/git-receive-pack"
					st.HttpRequest.Headers["Content-Type"].Values[0] = "application/x-git-receive-pack-request"
				}
				if name == "declared" {
					st.HttpRequest.ContentLength = 5
				}
				m.eof = false
				m.remaining = -1
				m.limit = 128
				m.chunks = make(chan *pb.HttpBodyChunk, 1)
				if name != "stalled" {
					data := want
					if name == "overflow" {
						data += "x"
					}
					m.chunks <- &pb.HttpBodyChunk{Data: []byte(data), Eof: true}
					m.ended.Store(true)
				}
			}
			group := readGroup{}
			if name == "cleanup" {
				group.verify = io.ErrClosedPipe
			}
			timeout := 3 * time.Second
			if name == "stalled" {
				timeout = 100 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			called := false
			err := op.readHTTP(ctx, native.NewPool(), group, ReadLimits{UID: 1001, GID: 1002, IDBytes: 8192, TmpBytes: 1 << 20, BodyBytes: 4}, func(_ context.Context, req native.CGI, ep *filepipe.Endpoint, l adapter.Launch, tmp uint64, in, out *os.File) error {
				called = true
				data, e := io.ReadAll(in)
				if e != nil || string(data) != want || req.Length != int64(len(want)) || req.Discovery != (want == "") || req.Receive != req.Discovery || ep == nil || l.Writable != 0 || tmp != 1<<20 {
					t.Error("invalid launch", req, string(data), e)
				}
				if name == "bad CGI" {
					kind = "invalid"
				}
				if _, e = io.WriteString(out, "Content-Type: application/x-"+kind+"\r\n\r\n0000"); e != nil {
					return e
				}
				if name == "exit" {
					return io.ErrUnexpectedEOF
				}
				return nil
			})
			success := name == "discovery" || name == "upload"
			if success != (err == nil) || op.res.complete() != success || called != (success || name == "bad CGI" || name == "exit" || name == "cleanup") {
				t.Fatal(err, called, op.res.complete())
			}
			if name == "stalled" && !errors.Is(err, context.DeadlineExceeded) || name == "cleanup" && !errors.Is(err, native.ErrResidual) || name == "exit" && !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatal(err)
			}
			if success {
				if len(w.out) != 3 {
					t.Fatal(len(w.out))
				}
				<-w.out
				if string((<-w.out).GetHttpResponseChunk().Data) != "0000" || !(<-w.out).GetHttpResponseChunk().Eof {
					t.Fatal("response")
				}
			}
		})
	}
}
