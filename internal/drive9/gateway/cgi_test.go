package gateway

import (
	"bytes"
	"context"
	"io"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/iotest"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

func (op *Operation) testEnv(n int64) ([]string, error) {
	req, err := op.cgiRequest(n)
	if err != nil {
		return nil, err
	}
	return req.Environment(), nil
}
func TestCGIEnvironment(t *testing.T) {
	st := discovery()
	st.Limits = &pb.SessionLimits{MaxPushBytes: 100}
	st.HttpRequest.Headers = map[string]*pb.HeaderValues{"Authorization": {Values: []string{"private"}}, "Cookie": {Values: []string{"private"}}, "Git-Protocol": {Values: []string{"version=2:review-test=x"}}}
	op := &Operation{start: st}
	env, e := op.testEnv(0)
	if e != nil || strings.Contains(strings.Join(env, " "), "private") || !slices.Contains(env, "HTTP_GIT_PROTOCOL=version=2:review-test=x") || !slices.Contains(env, "PATH_INFO=/repo.git/info/refs") {
		t.Fatal(e, env)
	}
	st.HttpRequest.Method = "POST"
	st.HttpRequest.Path = "/gs1/demo.git/git-receive-pack"
	st.HttpRequest.HasBody = true
	st.HttpRequest.ContentLength = -1
	st.HttpRequest.RawQuery = ""
	for _, v := range [][]string{nil, {"application/x-git-upload-pack-request"}, {"a", "b"}} {
		st.HttpRequest.Headers["Content-Type"] = &pb.HeaderValues{Values: v}
		if _, err := op.testEnv(100); err != ErrProtocol {
			t.Fatal(err)
		}
	}
	st.HttpRequest.Headers["Content-Type"] = &pb.HeaderValues{Values: []string{"application/x-git-receive-pack-request"}}
	env, e = op.testEnv(100)
	if e != nil || !slices.Contains(env, "CONTENT_LENGTH=100") || !slices.Contains(env, "CONTENT_TYPE=application/x-git-receive-pack-request") {
		t.Fatal(e, env)
	}
	for _, n := range []int64{-2, 0, 101} {
		if _, e := op.testEnv(n); e == nil {
			t.Fatal(n)
		}
	}
	st.HttpRequest.ContentLength = 99
	if _, e := op.testEnv(100); e == nil {
		t.Fatal("wrong length")
	}
	st.HttpRequest.Headers["Git-Protocol"].Values[0] = "version=2\n"
	if _, e := op.testEnv(99); e == nil {
		t.Fatal("invalid header")
	}
}
func TestCGIResponseReject(t *testing.T) {
	op := cgiOperation(t, discovery(), nil)
	for _, h := range []string{"", "Pragma: no-cache", "Status: 403 Forbidden", "Content-Type: text/plain", "Expires: " + strings.Repeat("x", 8192), "Content-Type: application/x-git-receive-pack-advertisement\nSet-Cookie: no", "Content-Type: application/x-git-receive-pack-advertisement\nContent-Type: application/x-git-receive-pack-advertisement"} {
		if e := op.ForwardCGI(strings.NewReader(h + "\n\n")); e != ErrProtocol {
			t.Fatal(e)
		}
	}
}
func TestLocalCGIDiscovery(t *testing.T) {
	git, e := exec.LookPath("git")
	if e != nil {
		t.Skip("Git required")
	}
	dir := t.TempDir()
	if out, e := exec.Command(git, "init", "--bare", filepath.Join(dir, "repo.git")).CombinedOutput(); e != nil {
		t.Fatal(e, string(out))
	}
	if out, e := exec.Command(git, "-C", filepath.Join(dir, "repo.git"), "config", "http.receivepack", "false").CombinedOutput(); e != nil {
		t.Fatal(e, string(out))
	}
	for _, svc := range []string{"git-upload-pack", "git-receive-pack"} {
		s, w, _, st := setup(t, func(ctx context.Context, op *Operation) error {
			env, e := op.testEnv(0)
			if e != nil {
				return e
			}
			// Only this fixture substitutes a local bare repository.
			env[slices.Index(env, "GIT_PROJECT_ROOT=/")] = "GIT_PROJECT_ROOT=" + dir
			cmd := exec.CommandContext(ctx, git, "http-backend")
			cmd.Env = env
			raw, e := cmd.Output()
			if e != nil {
				t.Error(e)
				return e
			}
			if e := op.ForwardCGI(bytes.NewReader(raw)); e != nil {
				return e
			}
			return op.WriteBody(nil, true)
		})
		st.Limits.MaxFrameBytes = 256 << 10
		st.Principal = discovery().Principal
		st.HttpRequest = discovery().HttpRequest
		st.HttpRequest.RawQuery = "service=" + svc
		st.HttpRequest.Headers = map[string]*pb.HeaderValues{"Content-Type": {Values: []string{"text/plain"}}}
		if e := s.Handle(w); e != nil {
			t.Fatal(e)
		}
		if w.next(t).GetHttpResponseHead().GetStatusCode() != 200 {
			t.Fatal(svc)
		}
		if b := w.next(t).GetHttpResponseChunk(); !bytes.Contains(b.GetData(), []byte("# service="+svc)) || b.GetEof() {
			t.Fatal(b)
		}
		if !w.next(t).GetHttpResponseChunk().GetEof() {
			t.Fatal("missing EOF")
		}
	}
}

func TestLocalCGIUploadPackV2(t *testing.T) {
	git, e := exec.LookPath("git")
	if e != nil {
		t.Skip("Git required")
	}
	dir := t.TempDir()
	if out, e := exec.Command(git, "init", "--bare", filepath.Join(dir, "repo.git")).CombinedOutput(); e != nil {
		t.Fatal(e, string(out))
	}
	st := discovery()
	const request = "0014command=ls-refs\n00010000"
	st.Limits = &pb.SessionLimits{MaxPushBytes: 100}
	st.HttpRequest = &pb.HttpRequestMeta{Method: "POST", Path: "/gs1/demo.git/git-upload-pack", ContentLength: int64(len(request)), HasBody: true, Headers: map[string]*pb.HeaderValues{
		"Content-Type": {Values: []string{"application/x-git-upload-pack-request"}},
		"Git-Protocol": {Values: []string{"version=2:review-test=x"}},
	}}
	op := &Operation{start: st}
	env, e := op.testEnv(int64(len(request)))
	if e != nil {
		t.Fatal(e)
	}
	env[slices.Index(env, "GIT_PROJECT_ROOT=/")] = "GIT_PROJECT_ROOT=" + dir
	cmd := exec.CommandContext(t.Context(), git, "http-backend")
	cmd.Env = env
	cmd.Stdin = strings.NewReader(request)
	out, e := cmd.Output()
	if e != nil || !bytes.Contains(out, []byte("Content-Type: application/x-git-upload-pack-result")) || !bytes.HasSuffix(out, []byte("0000")) {
		t.Fatal(e, string(out))
	}
	w := &wire{ctx: t.Context(), out: make(chan *pb.AGSFrame, 4)}
	op = cgiOperation(t, st, w)
	if e := op.ForwardCGI(bytes.NewReader(out)); e != nil {
		t.Fatal(e)
	}
	if w.next(t).GetHttpResponseHead().GetStatusCode() != 200 || string(w.next(t).GetHttpResponseChunk().GetData()) != "0000" {
		t.Fatal("bad v2 response")
	}
}

func TestCGIProtocolParameters(t *testing.T) {
	st := discovery()
	st.Limits = &pb.SessionLimits{MaxPushBytes: 100}
	op := &Operation{start: st}
	for _, value := range []string{"version=2:review-test=x", "future:version=2", strings.Repeat("a", 8192)} {
		st.HttpRequest.Headers = map[string]*pb.HeaderValues{"git-protocol": {Values: []string{value}}}
		env, e := op.testEnv(0)
		if e != nil || !slices.Contains(env, "HTTP_GIT_PROTOCOL="+value) {
			t.Fatal(e)
		}
	}
	st.HttpRequest.Headers["Git-Protocol"] = &pb.HeaderValues{Values: []string{"version=2"}}
	if _, e := op.testEnv(0); e != ErrProtocol {
		t.Fatal(e)
	}
	for _, values := range [][]string{nil, {""}, {"version=2", "version=1"}, {"x\x00"}, {"x\t"}, {"x\r"}, {"x\n"}, {"x\x7f"}, {"é"}, {strings.Repeat("a", 8193)}} {
		st.HttpRequest.Headers = map[string]*pb.HeaderValues{"Git-Protocol": {Values: values}}
		if _, e := op.testEnv(0); e != ErrProtocol {
			t.Fatal(e)
		}
	}
}

func TestCGIFailedBodyDoesNotFinish(t *testing.T) {
	s, w, _, st := setup(t, func(_ context.Context, op *Operation) error {
		src := io.MultiReader(strings.NewReader("Content-Type: application/x-git-receive-pack-advertisement\r\n\r\n12345678"), iotest.ErrReader(io.ErrUnexpectedEOF))
		e := op.ForwardCGI(src)
		if e != io.ErrUnexpectedEOF {
			t.Fatal(e)
		}
		return e
	})
	st.Principal = discovery().Principal
	st.HttpRequest = discovery().HttpRequest
	if e := s.Handle(w); e == nil {
		t.Fatal("accepted truncated body")
	}
	if w.next(t).GetHttpResponseHead().GetStatusCode() != 200 {
		t.Fatal("missing head")
	}
	for _, want := range []string{"1234", "5678"} {
		b := w.next(t).GetHttpResponseChunk()
		if string(b.GetData()) != want || b.GetEof() {
			t.Fatal(b)
		}
	}
	if len(w.out) != 0 {
		t.Fatal("extra frames")
	}
}

func cgiOperation(t *testing.T, st *pb.SessionStart, w stream) *Operation {
	ctx, cancel := context.WithCancelCause(t.Context())
	t.Cleanup(func() { cancel(nil) })
	return &Operation{start: st, mux: &mux{ctx: ctx, cancel: cancel, wire: w, frame: 4096, check: func(ctx context.Context, _ bool) error { return ctx.Err() }}}
}

type brokenCGIWire struct{ *wire }

func (w brokenCGIWire) Send(f *pb.AGSFrame) error {
	if f.GetHttpResponseChunk() != nil {
		return io.ErrClosedPipe
	}
	return w.wire.Send(f)
}

func TestCGIForwardBoundaries(t *testing.T) {
	for _, op := range []*Operation{nil, {}, {start: &pb.SessionStart{}}} {
		if _, e := op.testEnv(0); e != ErrProtocol {
			t.Fatal(e)
		}
		if e := op.ForwardCGI(strings.NewReader("")); e != ErrProtocol {
			t.Fatal(e)
		}
	}
	w := &wire{ctx: t.Context(), out: make(chan *pb.AGSFrame, 4)}
	st := discovery()
	op := cgiOperation(t, st, brokenCGIWire{w})
	if e := op.ForwardCGI(nil); e != ErrProtocol {
		t.Fatal(e)
	}
	const header = "Content-Type: application/x-git-receive-pack-advertisement\n"
	if e := op.ForwardCGI(strings.NewReader(header)); e != ErrProtocol {
		t.Fatal(e)
	}
	st.HttpRequest = &pb.HttpRequestMeta{Method: "POST", Path: "/gs1/demo.git/git-receive-pack", HasBody: true, ContentLength: 4}
	if e := op.ForwardCGI(strings.NewReader("Content-Type: application/x-git-receive-pack-result\n\n0000")); e != ErrProtocol || len(w.out) != 0 {
		t.Fatal(e)
	}
	st.HttpRequest = discovery().HttpRequest
	if e := op.ForwardCGI(strings.NewReader(header + "\n0000")); e != io.ErrClosedPipe || len(w.out) != 1 {
		t.Fatal(e)
	}
}

func TestCGIServiceConfig(t *testing.T) {
	st := discovery()
	st.Limits = &pb.SessionLimits{MaxPushBytes: 100}
	for _, receive := range []bool{true, false} {
		if !receive {
			st.HttpRequest.RawQuery = "service=git-upload-pack"
		}
		env, e := (&Operation{start: st}).testEnv(0)
		if e != nil {
			t.Fatal(e)
		}
		service := "false"
		if receive {
			service = "true"
		}
		for _, v := range []string{"GIT_CONFIG_COUNT=10", "GIT_CONFIG_KEY_1=receive.procReceiveRefs", "GIT_CONFIG_VALUE_1=", "GIT_CONFIG_KEY_4=receive.procReceiveRefs", "GIT_CONFIG_VALUE_4=refs/", "GIT_CONFIG_KEY_5=http.receivepack", "GIT_CONFIG_VALUE_5=" + service, "GIT_CONFIG_KEY_6=http.uploadpack", "GIT_CONFIG_VALUE_6=true", "GIT_CONFIG_KEY_7=gc.auto", "GIT_CONFIG_VALUE_7=0", "GIT_CONFIG_KEY_8=uploadpack.allowAnySHA1InWant", "GIT_CONFIG_VALUE_8=false", "GIT_CONFIG_KEY_9=core.fsmonitor", "GIT_CONFIG_VALUE_9=false"} {
			if !slices.Contains(env, v) {
				t.Fatal(v)
			}
		}
	}
}
