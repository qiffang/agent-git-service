package receive

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func command(u Update) string { return u.Old + " " + u.New + " " + u.Ref }
func TestLimits(t *testing.T) {
	check := func(raw string, ok bool) {
		t.Helper()
		i, r, err := Freeze(strings.NewReader(raw))
		if (err == nil) != ok {
			t.Fatalf("length %d err=%v want ok=%v", len(raw), err, ok)
		}
		if err != nil {
			if r != nil || len(i.Updates) > 0 {
				t.Fatal("partially admitted")
			}
			return
		}
		if _, err := New(i, func(context.Context, Intent) (map[string]bool, error) { panic("unexpected publication") }); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	packet(&buf, command(a)+"\x00report-status push-options")
	prefix := buf.String() + "0000"
	for n := range 4096 {
		packet(&buf, command(b)+fmt.Sprint(n))
		if n == 4094 {
			check(buf.String()+"00000000", true)
		}
	}
	check(buf.String()+"00000000", false)
	opt := "0005x"
	check(prefix+strings.Repeat(opt, 4096)+"0000", true)
	check(prefix+strings.Repeat(opt, 4097)+"0000", false)
	check(prefix+"fff0"+strings.Repeat("x", 65516)+"0000", true)
	check(prefix+"fff1"+strings.Repeat("x", 65517)+"0000", false)
	for _, size := range []int{1 << 20, 1<<20 + 1} {
		buf.Reset()
		buf.WriteString(prefix)
		for size-buf.Len()-4 > 65520 {
			packet(&buf, strings.Repeat("x", 64000))
		}
		packet(&buf, strings.Repeat("x", size-buf.Len()-8))
		flush(&buf)
		check(buf.String(), size == 1<<20)
	}
	for _, f := range []string{"report-status\x00 atomic", "report-status\tatomic", "report-status\r", "report-status\u00a0atomic", "report-status object-format=sha256"} {
		buf.Reset()
		packet(&buf, command(a)+"\x00"+f)
		flush(&buf)
		check(buf.String(), false)
	}
	for _, o := range []string{"x\n", "x\x00"} {
		buf.Reset()
		packet(&buf, o)
		check(prefix+buf.String()+"0000", false)
	}
	buf.Reset()
	packet(&buf, command(a)+"\x00report-status")
	packet(&buf, command(a))
	flush(&buf)
	check(buf.String(), false)
	buf.Reset()
	packet(&buf, "push-cert\x00report-status")
	flush(&buf)
	check(buf.String(), false)
	buf.Reset()
	packet(&buf, "shallow "+a.New)
	check(buf.String()+prefix+"0000", true)
}

type failAfter struct {
	dst  io.Writer
	left int
}

func (w *failAfter) Write(p []byte) (int, error) {
	if w.left == 0 {
		return 0, io.ErrClosedPipe
	}
	w.left--
	return w.dst.Write(p)
}
func TestLostReply(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "ags-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "sock")
	hook := filepath.Join(dir, "hook")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	build := exec.CommandContext(ctx, "go", "build", "-ldflags", "-X main.socket="+socket, "-o", hook, "../../../cmd/ags-proc-receive")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	for _, n := range []int{2, 3, 4} {
		l, err := net.Listen("unix", socket)
		if err != nil {
			t.Fatal(err)
		}
		l.(*net.UnixListener).SetDeadline(time.Now().Add(5 * time.Second))
		calls := 0
		committed := map[string]bool{}
		g, err := New(Intent{Updates: []Update{a, b}}, func(context.Context, Intent) (map[string]bool, error) {
			calls++
			committed[a.Ref] = true
			committed[b.Ref] = true
			return committed, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, hook)
		cmd.Stdin = strings.NewReader(wire("", a, b))
		var out bytes.Buffer
		cmd.Stdout = &out
		if err = cmd.Start(); err != nil {
			t.Fatal(err)
		}
		c, err := l.Accept()
		l.Close()
		if err != nil {
			t.Fatal(err)
		}
		c.SetDeadline(time.Now().Add(5 * time.Second))
		err = g.Serve(ctx, c, &failAfter{c, n})
		c.Close()
		if cmd.Wait() == nil || !errors.Is(err, ErrUnknown) || !errors.Is(err, io.ErrClosedPipe) || strings.Contains(out.String(), "refs/") {
			t.Fatalf("step %d err=%v output=%q", n, err, out.String())
		}
		if g.Serve(ctx, nil, nil) != ErrProtocol || calls != 1 || len(committed) != 2 {
			t.Fatal("lost durable outcome or republished")
		}
	}
}

// Exercise the same bytes through ingress parsing, receive-pack, the real
// hook binary, and a temporary Git transaction substituting for Drive9.
func TestRPC(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "ags-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	git := func(in io.Reader, args ...string) ([]byte, error) {
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Dir = dir
		cmd.Env = []string{"HOME=" + dir, "PATH=" + os.Getenv("PATH"), "GIT_CONFIG_NOSYSTEM=1"}
		cmd.Stdin = in
		return cmd.Output()
	}
	must := func(args ...string) string {
		t.Helper()
		out, e := git(nil, args...)
		if e != nil {
			t.Fatalf("%v %v", args, e)
		}
		return strings.TrimSpace(string(out))
	}
	must("init", "-q")
	must("-c", "user.name=test", "-c", "user.email=t@example.org", "commit", "--allow-empty", "-qm", "one")
	old := must("rev-parse", "HEAD")
	must("-c", "user.name=test", "-c", "user.email=t@example.org", "commit", "--allow-empty", "-qm", "two")
	next := must("rev-parse", "HEAD")
	must("clone", "--bare", ".", "repo.git")
	must("-C", "repo.git", "config", "receive.procReceiveRefs", "refs/")
	must("-C", "repo.git", "update-ref", b.Ref, old)
	del := "refs/heads/remove"
	must("-C", "repo.git", "update-ref", del, old)
	socket := filepath.Join(dir, "pub")
	cmd := exec.CommandContext(ctx, "go", "build", "-ldflags", "-X main.socket="+socket, "-o", filepath.Join(dir, "repo.git", "hooks", "proc-receive"), "../../../cmd/ags-proc-receive")
	if out, e := cmd.CombinedOutput(); e != nil {
		t.Fatalf("%v %s", e, out)
	}
	var buf bytes.Buffer
	packet(&buf, command(Update{old, next, b.Ref})+"\x00 report-status atomic")
	packet(&buf, command(Update{old, zero, del}))
	flush(&buf)
	pack, e := git(nil, "pack-objects", "--stdout")
	if e != nil {
		t.Fatal(e)
	}
	buf.Write(pack)
	intent, body, e := Freeze(&buf)
	if e != nil {
		t.Fatal(e)
	}
	gate, e := New(intent, func(ctx context.Context, i Intent) (map[string]bool, error) {
		if len(i.Updates) != 2 || !i.Atomic {
			return nil, ErrProtocol
		}
		tx := fmt.Sprintf("update %s %s %s\ndelete %s %s\n", b.Ref, next, old, del, old)
		_, e := git(strings.NewReader(tx), "-C", "repo.git", "update-ref", "--stdin")
		return map[string]bool{b.Ref: true, del: true}, e
	})
	if e != nil {
		t.Fatal(e)
	}
	l, e := net.Listen("unix", socket)
	if e != nil {
		t.Fatal(e)
	}
	done := make(chan error, 1)
	go func() {
		c, e := l.Accept()
		if e == nil {
			defer c.Close()
			c.SetDeadline(time.Now().Add(10 * time.Second))
			e = gate.Serve(ctx, c, c)
		}
		done <- e
	}()
	out, e := git(body, "receive-pack", "--stateless-rpc", "repo.git")
	l.Close()
	if ge := <-done; ge != nil || e != nil || !bytes.Contains(out, []byte("ok "+b.Ref)) || !bytes.Contains(out, []byte("ok "+del)) {
		t.Fatalf("gate %v git %v %q", ge, e, out)
	}
	if must("-C", "repo.git", "rev-parse", b.Ref) != next || must("-C", "repo.git", "for-each-ref", del) != "" {
		t.Fatal("wrong final refs")
	}
}
func TestFeatureMismatch(t *testing.T) {
	for _, features := range []string{"\x00push-options", "\x00atomic\x00", "\x00\tatomic"} {
		g, _ := New(Intent{Updates: []Update{a}}, func(context.Context, Intent) (map[string]bool, error) { panic("unexpected publish") })
		if e := g.Serve(t.Context(), strings.NewReader(wire(features, a)), io.Discard); !errors.Is(e, ErrProtocol) {
			t.Fatal(e)
		}
	}
}

func TestOptionBytes(t *testing.T) {
	for _, opt := range []string{"message=发布\t版本\r", "", "\xff"} {
		var in bytes.Buffer
		packet(&in, command(a)+"\x00report-status push-options")
		flush(&in)
		packet(&in, opt)
		flush(&in)
		i, _, e := Freeze(&in)
		if e != nil || len(i.Options) != 1 || i.Options[0] != opt {
			t.Fatalf("%q: %v", opt, e)
		}
	}
}
