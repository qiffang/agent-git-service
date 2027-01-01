//go:build linux || darwin

package native

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

func TestHookRelay(t *testing.T) {
	for _, mode := range []string{"slow", "ok", "denied", "no-hook", "malformed", "unknown", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			u := receive.Update{Old: strings.Repeat("1", 40), New: strings.Repeat("0", 40), Ref: "refs/heads/tmp"}
			calls := 0
			gate, err := receive.New(receive.Intent{Updates: []receive.Update{u}}, func(context.Context, receive.Intent) (map[string]bool, error) {
				calls++
				if mode == "slow" {
					time.Sleep(2200 * time.Millisecond)
				}
				if mode == "unknown" {
					return nil, io.ErrUnexpectedEOF
				}
				return map[string]bool{u.Ref: mode == "ok" || mode == "slow"}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			a, b := net.Pipe()
			result := make(chan error, 1)
			go func() { result <- servePublication(ctx, a, gate) }()
			if mode == "cancel" {
				cancel()
				defer b.Close()
				if <-result == nil {
					t.Fatal("cancel")
				}
				return
			}
			l, err := net.Listen("unix", t.TempDir()+"/hook")
			if err != nil {
				t.Fatal(err)
			}
			packet := func(s string) string { return fmt.Sprintf("%04x%s0000", len(s)+4, s) }
			err = runWithHook(l, b, func() error {
				if mode == "no-hook" {
					return nil
				}
				c, e := net.Dial("unix", l.Addr().String())
				if e != nil {
					return e
				}
				defer c.Close()
				if e = c.SetDeadline(time.Now().Add(5 * time.Second)); e != nil {
					return e
				}
				if mode == "malformed" {
					if _, e = io.WriteString(c, "xxxx"); e != nil {
						return e
					}
					// Keep the simulated Git process alive until the relay
					// accepts and rejects the packet. Otherwise listener close
					// can win the race and exercise the no-hook case instead.
					var reply [1]byte
					if n, err := c.Read(reply[:]); n != 0 || err != io.EOF {
						t.Errorf("malformed hook response: n=%d err=%v", n, err)
					}
					return nil
				}
				input := packet("version=1") + packet(u.Old+" "+u.New+" "+u.Ref)
				var out strings.Builder
				e = receive.Relay(strings.NewReader(input), &out, c)
				want := "ok " + u.Ref
				if mode == "denied" {
					want = "ng " + u.Ref + " denied"
				}
				if e == nil && out.String() != packet("version=1")+packet(want) {
					t.Error("wrong hook reply")
				}
				return e
			})
			serverErr := <-result
			success := mode == "ok" || mode == "slow" || mode == "denied" || mode == "no-hook"
			if (err == nil) != success || (serverErr == nil) != success || ctx.Err() != nil {
				t.Fatal(err, serverErr, ctx.Err())
			}
			if (calls == 1) != (mode == "ok" || mode == "slow" || mode == "denied" || mode == "unknown") {
				t.Fatal(calls)
			}
		})
	}
}

func deleteRequest() (receive.Update, string) {
	u := receive.Update{Old: strings.Repeat("1", 40), New: strings.Repeat("0", 40), Ref: "refs/heads/topic"}
	line := u.Old + " " + u.New + " " + u.Ref + "\x00report-status-v2 delete-refs\n"
	return u, fmt.Sprintf("%04x%s0000", len(line)+4, line)
}

// Exercise the double Relay and real proc-receive program without requiring
// Linux namespaces. Only the publishing decision and storage are simulated.
func TestGitHookHTTP(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	root, err := os.MkdirTemp("/tmp", "ags-hook-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	socket := filepath.Join(root, "hook")
	hooks := filepath.Join(root, "hooks")
	if b, e := exec.CommandContext(ctx, "git", "init", "-q", "--bare", filepath.Join(root, "repo.git")).CombinedOutput(); e != nil {
		t.Fatal(e, string(b))
	}
	if b, e := exec.CommandContext(ctx, "go", "build", "-ldflags", "-X main.socket="+socket, "-o", filepath.Join(hooks, "proc-receive"), "../../../cmd/ags-proc-receive").CombinedOutput(); e != nil {
		t.Fatal(e, string(b))
	}
	u, body := deleteRequest()
	for _, allow := range []bool{false, true} {
		calls := 0
		gate, e := receive.New(receive.Intent{Updates: []receive.Update{u}, ReportV2: true}, func(context.Context, receive.Intent) (map[string]bool, error) {
			calls++
			return map[string]bool{u.Ref: allow}, nil
		})
		if e != nil {
			t.Fatal(e)
		}
		l, e := net.Listen("unix", socket)
		if e != nil {
			t.Fatal(e)
		}
		a, b := net.Pipe()
		done := make(chan error, 1)
		go func() { done <- servePublication(ctx, a, gate) }()
		cmd := exec.CommandContext(ctx, "git", "http-backend")
		cmd.Env = CGI{Receive: true, Length: int64(len(body))}.Environment()
		cmd.Env[slices.Index(cmd.Env, "GIT_PROJECT_ROOT=/")] = "GIT_PROJECT_ROOT=" + root
		cmd.Env[slices.Index(cmd.Env, "GIT_CONFIG_VALUE_0=/usr/libexec/ags-hooks")] = "GIT_CONFIG_VALUE_0=" + hooks
		cmd.Stdin = strings.NewReader(body)
		var out bytes.Buffer
		cmd.Stdout = &out
		runErr := runWithHook(l, b, cmd.Run)
		serverErr := <-done
		if runErr != nil || serverErr != nil || calls != 1 {
			t.Fatal(runErr, serverErr, calls)
		}
		head, status, ok := bytes.Cut(out.Bytes(), []byte("\r\n\r\n"))
		if !ok || !bytes.Contains(head, []byte("Content-Type: application/x-git-receive-pack-result")) {
			t.Fatal("missing headers")
		}
		verified, e := gate.Report(bytes.NewReader(status))
		want := "ng " + u.Ref + " denied\n"
		if allow {
			want = "ok " + u.Ref + "\n"
		}
		if e != nil || !bytes.Contains(verified, []byte(want)) {
			t.Fatal(e, string(status))
		}
	}
}
