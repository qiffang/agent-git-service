//go:build linux || darwin

package native

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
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
	if err != nil || !c.Discovery || r.Mount.UID != 1000 || r.Mount.GID != 1001 || os.Getenv("PARENT_SENTINEL") != "" {
		os.Exit(11)
	}
	if mode == "bad-ready" {
		d[0]++
	}
	if sendRecord(os.NewFile(5, "ready"), d[:]) != nil {
		os.Exit(12)
	}
	if checkAck(os.NewFile(6, "start"), d) != nil {
		os.Exit(13)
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
	for _, mode := range []string{"ok", "bad-ready", "exit", "bad-result", "late-error", "adapter-error", "disconnect", "write", "receive", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			files := new(rootFiles)
			ep, ticket, err := filepipe.New(files)
			if err != nil {
				t.Fatal(err)
			}
			job := readJob{request: CGI{Discovery: true}, pid: 1, ipc: 2, network: 3, mount: mountSpec{ParentMountNS: 5, TmpBytes: 4096}, files: ep, launch: adapter.Launch{Frame: 4096, IDBytes: 100, UID: 1000, GID: 1001, Ticket: ticket}}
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
			if ctx.Err() != nil && mode != "cancel" {
				t.Fatal("waited for deadline")
			}
			if (err == nil) != (mode == "ok") {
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
