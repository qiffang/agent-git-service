//go:build linux || darwin

package native

import (
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

func TestHookRelay(t *testing.T) {
	for _, mode := range []string{"ok", "denied", "no-hook", "malformed", "unknown", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			u := receive.Update{Old: strings.Repeat("1", 40), New: strings.Repeat("0", 40), Ref: "refs/heads/tmp"}
			calls := 0
			gate, err := receive.New(receive.Intent{Updates: []receive.Update{u}}, func(context.Context, receive.Intent) (map[string]bool, error) {
				calls++
				if mode == "unknown" {
					return nil, io.ErrUnexpectedEOF
				}
				return map[string]bool{u.Ref: mode == "ok"}, nil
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
				if e = c.SetDeadline(time.Now().Add(3 * time.Second)); e != nil {
					return e
				}
				if mode == "malformed" {
					_, e = io.WriteString(c, "xxxx")
					return e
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
			success := mode == "ok" || mode == "denied" || mode == "no-hook"
			if (err == nil) != success || (serverErr == nil) != success || ctx.Err() != nil {
				t.Fatal(err, serverErr, ctx.Err())
			}
			if (calls == 1) != (mode == "ok" || mode == "denied" || mode == "unknown") {
				t.Fatal(calls)
			}
		})
	}
}
