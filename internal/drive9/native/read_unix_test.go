//go:build linux || darwin

package native

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

func TestReadChild(t *testing.T) {
	if len(os.Args) < 3 || os.Args[len(os.Args)-2] != "--read-test" {
		return
	}
	mode := os.Args[len(os.Args)-1]
	if mode == "exit" {
		os.Exit(10)
	}
	r, c, d, err := decodeInit(os.NewFile(4, "config"))
	push := strings.HasPrefix(mode, "push-")
	if err != nil || push != (!c.Discovery && c.Receive) || push != (r.Mount.Writable == 1) || push != (r.Version == 2) || r.Mount.UID != 1000 || r.Mount.GID != 1001 || os.Getenv("PARENT_SENTINEL") != "" {
		os.Exit(11)
	}
	if mode == "bad-ready" {
		d[0]++
	}
	if sendRecord(os.NewFile(5, "ready"), mountReady(d, 42)) != nil {
		os.Exit(12)
	}
	if checkAck(os.NewFile(6, "start"), d) != nil {
		os.Exit(13)
	}
	if push {
		f := os.NewFile(9, "hook")
		if mode == "push-ok" {
			line := strings.Repeat("1", 40) + " " + strings.Repeat("0", 40) + " refs/heads/tmp"
			input := fmt.Sprintf("000dversion=10000%04x%s0000", len(line)+4, line)
			var out strings.Builder
			if _, err = f.Write([]byte{1}); err != nil || receive.Relay(strings.NewReader(input), &out, f) != nil || !strings.Contains(out.String(), "ok refs/heads/tmp") {
				os.Exit(20)
			}
		} else if mode == "push-none" {
			f.Write([]byte{0})
		} else if mode == "push-bad" {
			f.Write([]byte{2})
		}
		f.Close()
	}
	if mode == "stall" {
		time.Sleep(time.Minute)
		os.Exit(14)
	}
	if mode == "bad-result" {
		d[0]++
	}
	if _, err = os.Stdout.WriteString("fixture"); err != nil {
		os.Exit(15)
	}
	if sendRecord(os.NewFile(7, "result"), d[:]) != nil {
		os.Exit(16)
	}
	if checkAck(os.NewFile(8, "finish"), d) != nil {
		os.Exit(17)
	}
	if mode == "late-error" {
		os.Exit(18)
	}
	os.Exit(0)
}

func TestReadSupervisor(t *testing.T) {
	t.Setenv("PARENT_SENTINEL", "private")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"ok", "bad-ready", "missing-connection", "exit", "bad-result", "late-error", "adapter-error", "disconnect", "write", "receive", "cancel", "push-ok", "push-none", "push-bad", "push-eof", "missing-gate", "read-gate"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			files := new(rootFiles)
			ep, ticket, err := filepipe.New(files)
			if err != nil {
				t.Fatal(err)
			}
			watch := &connectionWatch{exists: func(id uint32) (bool, error) { return id == 42 && mode != "missing-connection", nil }}
			job := httpJob{watch: watch, startCmd: (*exec.Cmd).Start, request: CGI{Discovery: true}, pid: 1, ipc: 2, network: 3, mount: mountSpec{ParentMountNS: 5, TmpBytes: 4096}, files: ep, launch: adapter.Launch{Frame: 4096, IDBytes: 100, UID: 1000, GID: 1001, Ticket: ticket}}
			calls := 0
			if strings.HasPrefix(mode, "push-") || mode == "missing-gate" || mode == "read-gate" {
				if mode != "read-gate" {
					job.request = CGI{Receive: true, Length: 100}
					job.mount.Writable, job.launch.Writable = 1, 1
				}
				if mode != "missing-gate" {
					u := receive.Update{Old: strings.Repeat("1", 40), New: strings.Repeat("0", 40), Ref: "refs/heads/tmp"}
					job.gate, err = receive.New(receive.Intent{Updates: []receive.Update{u}}, func(context.Context, receive.Intent) (map[string]bool, error) {
						calls++
						return map[string]bool{u.Ref: true}, nil
					})
					if err != nil {
						t.Fatal(err)
					}
				}
			}
			if mode == "write" {
				job.launch.Writable = 1
			}
			if mode == "receive" {
				job.request = CGI{Receive: true, Length: 10}
			}
			if mode == "cancel" {
				cancel()
			}
			dev, err := os.Open(os.DevNull)
			if err != nil {
				t.Fatal(err)
			}
			input, w, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			w.Close()
			r, output, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			err = job.run(ctx, dev, input, output, func(run context.Context) *exec.Cmd {
				m := mode
				if m == "disconnect" {
					m = "stall"
				}
				return exec.CommandContext(run, exe, "-test.run=^TestReadChild$", "--", "--read-test", m)
			}, func(run context.Context) *exec.Cmd {
				m := "ok"
				if mode == "adapter-error" {
					m = "wrong"
				}
				if mode == "disconnect" {
					m = "disconnect"
				}
				return exec.CommandContext(run, exe, "-test.run=^TestAdapterChild$", "--", "--adapter-test", m)
			})
			if e := watch.verifyHandles(); e != nil {
				t.Fatal("retained handle", e)
			}
			if err == nil {
				want := 20
				if job.gate != nil {
					want += 3
				}
				if len(watch.handles) != want {
					t.Fatal("tracked handles", len(watch.handles), want)
				}
			}
			if err == nil && (!watch.pending || watch.id != 42) {
				t.Fatal("missing connection observation")
			}
			if mode == "missing-connection" && (files.calls.Load() != 0 || watch.verifyGone() == nil) {
				t.Fatal("unconfirmed connection")
			}
			if ctx.Err() != nil && mode != "cancel" {
				t.Fatal("waited for deadline")
			}
			if (calls == 1) != (mode == "push-ok") {
				t.Fatal("publication count", calls)
			}
			if (err == nil) != (mode == "ok" || mode == "push-ok" || mode == "push-none") {
				t.Fatal(mode, err)
			}
			for _, f := range []*os.File{dev, input, output} {
				if _, e := f.Stat(); e == nil {
					t.Fatal("fd retained")
				}
			}
			b, e := io.ReadAll(r)
			if e != nil || mode == "ok" && !bytes.Equal(b, []byte("fixture")) {
				t.Fatal("output", e)
			}
			if (mode == "bad-ready" || mode == "exit" || mode == "write" || mode == "receive" || mode == "cancel") && files.calls.Load() != 0 {
				t.Fatal("early attachment")
			}
		})
	}
}
