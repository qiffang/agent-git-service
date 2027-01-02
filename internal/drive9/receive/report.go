package receive

import (
	"bytes"
	"errors"
	"io"
	"strings"
)

var ErrReport = errors.New("receive-pack status conflicts with publication")

// Report runs after the process and hook have exited. Consume and check
// the complete response before returning any bytes. A ref omitted from
// the hook can only have been rejected by Git before publication.
func (g *Gate) Report(src io.Reader) ([]byte, error) {
	if g == nil || src == nil {
		return nil, ErrUnknown
	}
	var confirmed map[string]bool
	if !g.used.CompareAndSwap(false, true) {
		result := g.confirmed.Load()
		if result == nil {
			return nil, ErrUnknown
		}
		confirmed = *result
	}
	const maxReport = 2 << 20
	raw, e := io.ReadAll(io.LimitReader(src, maxReport+1))
	if e != nil || len(raw) > maxReport {
		return nil, ErrReport
	}
	if g.sideband {
		raw, e = unband(raw)
		if e != nil {
			return nil, e
		}
	}
	r := bytes.NewReader(raw)
	first, end, e := read(r)
	if e != nil || end || first != "unpack ok\n" {
		return nil, ErrReport
	}
	seen := make(map[string]bool, len(g.expected))
	var out bytes.Buffer
	if e = packet(&out, first); e != nil {
		return nil, e
	}
	for range len(g.expected) {
		line, end, e := read(r)
		if e != nil || end || !strings.HasSuffix(line, "\n") {
			return nil, ErrReport
		}
		kind, tail, ok := strings.Cut(strings.TrimSuffix(line, "\n"), " ")
		if !ok || strings.ContainsAny(tail, "\r\n\x00") {
			return nil, ErrReport
		}
		ref, reason, hasReason := strings.Cut(tail, " ")
		if _, known := g.expected[ref]; !known || seen[ref] {
			return nil, ErrReport
		}
		seen[ref] = true
		switch kind {
		case "ok":
			if hasReason || !confirmed[ref] {
				return nil, ErrReport
			}
		case "ng":
			if !hasReason || reason == "" || confirmed[ref] {
				return nil, ErrReport
			}
			line = "ng " + ref + " denied\n"
		default:
			return nil, ErrReport
		}
		if e = packet(&out, line); e != nil {
			return nil, e
		}
	}
	if _, end, e = read(r); e != nil || !end || r.Len() != 0 {
		return nil, ErrReport
	}
	if e = flush(&out); e != nil {
		return nil, e
	}
	if !g.sideband {
		return out.Bytes(), nil
	}
	var band bytes.Buffer
	for out.Len() > 0 {
		if e = packet(&band, "\x01"+string(out.Next(65515))); e != nil {
			return nil, e
		}
	}
	if e = flush(&band); e != nil {
		return nil, e
	}
	return band.Bytes(), nil
}

// Progress is untrusted and discarded. Fatal or unknown bands abort.
func unband(raw []byte) ([]byte, error) {
	var out bytes.Buffer
	r := bytes.NewReader(raw)
	for {
		line, end, e := read(r)
		if e != nil {
			return nil, ErrReport
		}
		if end && r.Len() == 0 {
			return out.Bytes(), nil
		}
		if end || len(line) == 0 {
			return nil, ErrReport
		}
		switch line[0] {
		case 1:
			out.WriteString(line[1:])
		case 2:
		default:
			return nil, ErrReport
		}
	}
}
