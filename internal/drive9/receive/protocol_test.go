package receive

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

var a = Update{zero, strings.Repeat("1", 40), "refs/heads/main"}
var b = Update{zero, strings.Repeat("2", 40), "refs/heads/feat"}

func wire(features string, updates ...Update) string {
	var buf bytes.Buffer
	packet(&buf, "version=1"+features)
	flush(&buf)
	for _, u := range updates {
		packet(&buf, u.Old+" "+u.New+" "+u.Ref)
	}
	flush(&buf)
	return buf.String()
}
func TestGate(t *testing.T) {
	for _, tc := range []struct {
		name, wire string
		atomic     bool
		result     map[string]bool
		want       error
	}{
		{"mixed", wire("", a, b), false, map[string]bool{a.Ref: false, b.Ref: true}, nil},
		{"subset", wire("", b), false, map[string]bool{b.Ref: true}, nil},
		{"partialAtomic", wire("\x00atomic", a), true, nil, ErrProtocol},
		{"wrongAtomic", wire("", a, b), true, nil, ErrProtocol},
		{"mixedAtomic", wire("\x00atomic", a, b), true, map[string]bool{a.Ref: false, b.Ref: true}, ErrUnknown},
		{"duplicate", wire("", a, a), false, nil, ErrProtocol},
		{"changed", wire("", Update{zero, b.New, a.Ref}), false, nil, ErrProtocol},
		{"unexpectedFeature", wire("\x00unknown", b), false, nil, ErrProtocol},
		{"lost", wire("", a), false, nil, ErrUnknown},
		{"wrongResult", wire("", a), false, map[string]bool{b.Ref: true}, ErrUnknown},
		{"badHeader", "0001", false, nil, ErrProtocol},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			i := Intent{Updates: []Update{a, b}, Atomic: tc.atomic}
			g, err := New(i, func(ctx context.Context, req Intent) (map[string]bool, error) { calls++; return tc.result, nil })
			if err != nil {
				t.Fatal(err)
			}
			i.Updates[0] = b
			var out bytes.Buffer
			if err = g.Serve(t.Context(), strings.NewReader(tc.wire), &out); !errors.Is(err, tc.want) {
				t.Fatalf("got %v want %v", err, tc.want)
			}
			if tc.want == ErrProtocol && calls != 0 {
				t.Fatal("published invalid request")
			}
			if tc.want != nil && strings.Contains(out.String(), "refs/") {
				t.Fatal("reported unconfirmed result")
			}
			if tc.want == nil && !strings.Contains(out.String(), "ok "+b.Ref) {
				t.Fatal(out.String())
			}
			if g.Serve(t.Context(), nil, nil) != ErrProtocol {
				t.Fatal("reused gate")
			}
		})
	}
}
func TestCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	g, _ := New(Intent{Updates: []Update{a}}, func(context.Context, Intent) (map[string]bool, error) {
		t.Fatal("published canceled request")
		return nil, nil
	})
	if err := g.Serve(ctx, strings.NewReader(wire("", a)), io.Discard); err != context.Canceled {
		t.Fatal(err)
	}
}
func TestGitPush(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	run := func(fail bool, argv ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, "git", argv...)
		cmd.Dir = dir
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null"}
		out, err := cmd.CombinedOutput()
		if (err != nil) != fail {
			t.Fatalf("git %v: %v %s", argv, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	run(false, "init", "-q")
	run(false, "-c", "user.name=example", "-c", "user.email=test@example.org", "commit", "--allow-empty", "-qm", "base")
	id := run(false, "rev-parse", "HEAD")
	socketDir, err := os.MkdirTemp("/tmp", "ags-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(socketDir)
	socket := filepath.Join(socketDir, "hook")
	for _, atomic := range []bool{false, true} {
		repo := "normal.git"
		capture := filepath.Join(dir, "capture")
		if err := os.WriteFile(capture, []byte("#!/bin/sh\ngit receive-pack \"$@\" | tee report.bin\n"), 0700); err != nil {
			t.Fatal(err)
		}
		args := []string{"push", "--receive-pack=./capture", "--porcelain", "-o", "message=发布\t版本\r"}
		if atomic {
			repo = "atomic.git"
			args = append(args, "--atomic")
		}
		run(false, "init", "--bare", "-q", repo)
		run(false, "-C", repo, "config", "receive.procReceiveRefs", "refs/")
		run(false, "-C", repo, "config", "receive.advertisePushOptions", "true")
		cmd := exec.CommandContext(ctx, "go", "build", "-ldflags", "-X main.socket="+socket, "-o", filepath.Join(dir, repo, "hooks", "proc-receive"), "../../../cmd/ags-proc-receive")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v %s", err, out)
		}
		listener, err := net.Listen("unix", socket)
		if err != nil {
			t.Fatal(err)
		}
		updates := []Update{{zero, id, a.Ref}, {zero, id, b.Ref}}
		gate, err := New(Intent{Updates: updates, SideBand64K: true, Atomic: atomic, PushOptions: true, Options: []string{"message=发布\t版本\r"}}, func(ctx context.Context, i Intent) (map[string]bool, error) {
			if len(i.Updates) != 2 || i.Atomic != atomic {
				return nil, ErrProtocol
			}
			if !atomic {
				cmd := exec.CommandContext(ctx, "git", "-C", filepath.Join(dir, repo), "update-ref", b.Ref, id, zero)
				cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "GIT_CONFIG_NOSYSTEM=1"}
				if err := cmd.Run(); err != nil {
					return nil, err
				}
			}
			return map[string]bool{a.Ref: false, b.Ref: !atomic}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			c, e := listener.Accept()
			if e == nil {
				defer c.Close()
				c.SetDeadline(time.Now().Add(10 * time.Second))
				e = gate.Serve(ctx, c, c)
			}
			done <- e
		}()
		out := run(true, append(args, repo, "HEAD:"+a.Ref, "HEAD:"+b.Ref)...)
		listener.Close()
		if err = <-done; err != nil || !strings.Contains(out, "denied") {
			t.Fatalf("%v %s", err, out)
		}
		raw, e := os.ReadFile(filepath.Join(dir, "report.bin"))
		if e != nil {
			t.Fatal(e)
		}
		// Local transport includes the ref advertisement before the report.
		rd := bytes.NewReader(raw)
		for {
			_, end, e := read(rd)
			if e != nil {
				t.Fatal(e)
			}
			if end {
				break
			}
		}
		if _, e := gate.Report(rd); e != nil {
			t.Fatalf("native report %q %v", raw, e)
		}
		want := b.Ref
		if atomic {
			want = ""
		}
		if got := run(false, "-C", repo, "for-each-ref", "--format=%(refname)"); got != want {
			t.Fatalf("refs %q want %q", got, want)
		}
	}
}
func TestFreeze(t *testing.T) {
	var input bytes.Buffer
	packet(&input, a.Old+" "+a.New+" "+a.Ref+"\x00 report-status-v2 atomic push-options")
	flush(&input)
	packet(&input, "demo")
	flush(&input)
	input.WriteString("PACK")
	original := input.String()
	i, r, err := Freeze(&input)
	if err != nil || len(i.Updates) != 1 || i.Updates[0] != a || !i.Atomic || len(i.Options) != 1 || i.Options[0] != "demo" || input.String() != "PACK" {
		t.Fatalf("%+v %v", i, err)
	}
	got, err := io.ReadAll(r)
	if err != nil || string(got) != original {
		t.Fatal("stream changed")
	}
	for _, bad := range []string{"0000", original[:20], strings.Replace(original, "report-status-v2", "no-status-mode-x", 1)} {
		if _, _, err := Freeze(strings.NewReader(bad)); err == nil {
			t.Fatal("accepted invalid push")
		}
	}
}
func TestRelayIncomplete(t *testing.T) {
	var in bytes.Buffer
	packet(&in, "version=1")
	flush(&in)
	if Relay(&in, io.Discard, &bytes.Buffer{}) == nil {
		t.Fatal("accepted missing status")
	}
}

func TestInstallBeforePublication(t *testing.T) {
	for _, tc := range []struct {
		name   string
		update Update
		fail   error
		want   error
		order  string
	}{
		{"bad command", b, nil, ErrProtocol, ""},
		{"write failed", a, io.ErrShortWrite, io.ErrShortWrite, "install"},
		{"ok", a, nil, nil, "install publish"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			order := ""
			gate, err := New(Intent{Updates: []Update{a}}, func(context.Context, Intent) (map[string]bool, error) {
				order += " publish"
				return map[string]bool{a.Ref: true}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			err = gate.ServeWithInstall(t.Context(), strings.NewReader(wire("", tc.update)), io.Discard, func(context.Context) error { order += "install"; return tc.fail })
			if !errors.Is(err, tc.want) || order != tc.order {
				t.Fatal(err, order)
			}
		})
	}
}
