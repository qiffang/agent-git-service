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

func TestCGIEnvironment(t *testing.T) {
	st := discovery()
	st.Limits = &pb.SessionLimits{MaxPushBytes: 100}
	st.HttpRequest.Headers = map[string]*pb.HeaderValues{"Authorization": {Values: []string{"private"}}, "Cookie": {Values: []string{"private"}}, "Git-Protocol": {Values: []string{"version=2:review-test=x"}}}
	op := &Operation{start: st}
	env, e := op.CGIEnvironment(0)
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
		if _, err := op.CGIEnvironment(100); err != ErrProtocol {
			t.Fatal(err)
		}
	}
	st.HttpRequest.Headers["Content-Type"] = &pb.HeaderValues{Values: []string{"application/x-git-receive-pack-request"}}
	env, e = op.CGIEnvironment(100)
	if e != nil || !slices.Contains(env, "CONTENT_LENGTH=100") || !slices.Contains(env, "CONTENT_TYPE=application/x-git-receive-pack-request") {
		t.Fatal(e, env)
	}
	for _, n := range []int64{-1, 0, 101} {
		if _, e := op.CGIEnvironment(n); e == nil {
			t.Fatal(n)
		}
	}
	st.HttpRequest.ContentLength = 99
	if _, e := op.CGIEnvironment(100); e == nil {
		t.Fatal("wrong length")
	}
	st.HttpRequest.Headers["Git-Protocol"].Values[0] = "version=2\n"
	if _, e := op.CGIEnvironment(99); e == nil {
		t.Fatal("invalid header")
	}
}
func TestCGIResponseReject(t *testing.T) {
	op := &Operation{start: discovery()}
	for _, h := range []string{"Status: 403 Forbidden", "Content-Type: text/plain", "Expires: " + strings.Repeat("x", 8192), "Content-Type: application/x-git-receive-pack-advertisement\nSet-Cookie: no", "Content-Type: application/x-git-receive-pack-advertisement\nContent-Type: application/x-git-receive-pack-advertisement"} {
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
	for _, svc := range []string{"git-upload-pack", "git-receive-pack"} {
		s, w, _, st := setup(t, func(ctx context.Context, op *Operation) error {
			env, e := op.CGIEnvironment(0)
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
	env, e := op.CGIEnvironment(int64(len(request)))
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
}

func TestCGIProtocolParameters(t *testing.T) {
	st := discovery()
	st.Limits = &pb.SessionLimits{MaxPushBytes: 100}
	op := &Operation{start: st}
	for _, value := range []string{"version=2:review-test=x", "future:version=2", strings.Repeat("a", 8192)} {
		st.HttpRequest.Headers = map[string]*pb.HeaderValues{"git-protocol": {Values: []string{value}}}
		env, e := op.CGIEnvironment(0)
		if e != nil || !slices.Contains(env, "HTTP_GIT_PROTOCOL="+value) {
			t.Fatal(e)
		}
	}
	st.HttpRequest.Headers["Git-Protocol"] = &pb.HeaderValues{Values: []string{"version=2"}}
	if _, e := op.CGIEnvironment(0); e != ErrProtocol {
		t.Fatal(e)
	}
	for _, values := range [][]string{nil, {""}, {"version=2", "version=1"}, {"x\x00"}, {"x\t"}, {"x\r"}, {"x\n"}, {"x\x7f"}, {strings.Repeat("a", 8193)}} {
		st.HttpRequest.Headers = map[string]*pb.HeaderValues{"Git-Protocol": {Values: values}}
		if _, e := op.CGIEnvironment(0); e != ErrProtocol {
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
