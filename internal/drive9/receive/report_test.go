package receive

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
)

func TestReport(t *testing.T) {
	pkt := func(s string) string { return fmt.Sprintf("%04x%s", len(s)+4, s) }
	first := pkt("unpack ok\n")
	no := pkt("ng " + a.Ref + " private reason\n")
	yes := pkt("ok " + b.Ref + "\n")
	plain := first + no + yes + "0000"
	band := pkt("\x02private progress") + pkt("\x01"+plain[:6]) + pkt("\x01"+plain[6:]) + "0000"
	for _, tc := range []struct {
		name, raw string
		side, ok  bool
	}{
		{"mixed", plain, false, true}, {"split", band, true, true}, {"subset", plain, false, true},
		{"fabricated", first + pkt("ok "+a.Ref+"\n") + yes + "0000", false, false},
		{"duplicate", first + yes + yes + "0000", false, false}, {"missing", first + yes + "0000", false, false},
		{"truncated", plain[:len(plain)-1], false, false}, {"trailing", plain + "0000", false, false},
		{"fatal", pkt("\x03fatal") + band, true, false}, {"band trailing", band + "x", true, false},
		{"wrong band", plain, true, false}, {"lost", plain, false, false}, {"no hook", plain, false, false},
		{"oversized", strings.Repeat("a", 2<<20+1), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, e := New(Intent{Updates: []Update{a, b}, SideBand64K: tc.side}, func(_ context.Context, i Intent) (map[string]bool, error) {
				if tc.name == "lost" {
					return nil, ErrUnknown
				}
				result := map[string]bool{}
				for _, u := range i.Updates {
					result[u.Ref] = u.Ref == b.Ref
				}
				return result, nil
			})
			if e != nil {
				t.Fatal(e)
			}
			hook := wire("", a, b)
			if tc.name == "subset" {
				hook = wire("", b)
			}
			if tc.name != "no hook" {
				if e = g.Serve(t.Context(), strings.NewReader(hook), io.Discard); (e != nil) != (tc.name == "lost") {
					t.Fatal(e)
				}
			}
			out, e := g.Report(strings.NewReader(tc.raw))
			if tc.ok {
				if e != nil || strings.Contains(string(out), "private") || !strings.Contains(string(out), "ok "+b.Ref) || !strings.Contains(string(out), "ng "+a.Ref) {
					t.Fatal(string(out), e)
				}
			} else if e == nil || len(out) != 0 {
				t.Fatal(string(out), e)
			}
		})
	}
}

func TestNoHookAllDenied(t *testing.T) {
	g, err := New(Intent{Updates: []Update{a, b}}, func(context.Context, Intent) (map[string]bool, error) {
		t.Fatal("unexpected publication")
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	pkt := func(s string) string { return fmt.Sprintf("%04x%s", len(s)+4, s) }
	report := func(reason string) string {
		return pkt("unpack ok\n") + pkt("ng "+a.Ref+" "+reason+"\n") + pkt("ng "+b.Ref+" "+reason+"\n") + "0000"
	}
	got, err := g.Report(strings.NewReader(report("internal reason")))
	if err != nil || string(got) != report("denied") {
		t.Fatal(string(got), err)
	}
	if err = g.Serve(t.Context(), strings.NewReader(wire("", a, b)), io.Discard); err == nil {
		t.Fatal("late hook")
	}
}
