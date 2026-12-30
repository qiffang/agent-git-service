package adapter

import (
	"context"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"os"
	"testing"
	"time"
)

func TestHandshake(t *testing.T) {
	for _, tc := range []string{"ok", "wrong", "extra", "early exit", "short", "cancel", "no deadline"} {
		t.Run(tc, func(t *testing.T) {
			in, w, e := os.Pipe()
			if e != nil {
				t.Fatal(e)
			}
			defer in.Close()
			r, out, e := os.Pipe()
			if e != nil {
				t.Fatal(e)
			}
			defer out.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if tc == "no deadline" {
				ctx = context.Background()
			}
			l := Launch{Ticket: filepipe.Ticket{12}, Frame: 4096, IDBytes: 1000, UID: 1000, GID: 1000}
			done := make(chan error, 1)
			go func() { done <- l.Handshake(ctx, w, r) }()
			if tc != "no deadline" {
				got, err := ReadLaunch(in)
				if err != nil || got != l {
					t.Fatal("configuration")
				}
				b := got.Ticket[:]
				switch tc {
				case "wrong":
					b[0]++
				case "extra":
					b = append(b, 0)
				case "short":
					b = b[:31]
				case "early exit":
					b = nil
				case "cancel":
					cancel()
					b = nil
				}
				if len(b) > 0 {
					if _, e := out.Write(b); e != nil {
						t.Fatal(e)
					}
				}
				if tc != "cancel" {
					out.Close()
				}
			}
			select {
			case e := <-done:
				if (tc == "ok") != (e == nil) {
					t.Fatal(e)
				}
			case <-time.After(time.Second):
				t.Fatal("hung waiting for readiness")
			}
		})
	}
}
