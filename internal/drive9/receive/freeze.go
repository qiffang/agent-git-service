package receive

import (
	"bytes"
	"io"
	"strings"
)

// MaxPrefixBytes bounds the retained command and option prefix.
const MaxPrefixBytes = 1 << 20

// Freeze parses the commands and options of a decompressed receive-pack
// body. Only the bounded prefix is retained; the pack is streamed unmodified.
func Freeze(body io.Reader) (Intent, io.Reader, error) {
	var prefix bytes.Buffer
	r := io.TeeReader(io.LimitReader(body, MaxPrefixBytes), &prefix)
	var i Intent
	seen := map[string]bool{}
	for {
		line, end, err := read(r)
		if err != nil {
			return Intent{}, nil, err
		}
		if end {
			break
		}
		line = strings.TrimSuffix(line, "\n")
		if len(i.Updates) == 0 {
			if oid, ok := strings.CutPrefix(line, "shallow "); ok {
				if _, err := parse(oid + " " + zero + " refs/heads/check"); err != nil {
					return Intent{}, nil, err
				}
				i.ShallowOIDs = append(i.ShallowOIDs, oid)
				continue
			}
			cmd, fields, found := strings.Cut(line, "\x00")
			if !found || !printable(fields) {
				return Intent{}, nil, ErrProtocol
			}
			line = cmd
			report := false
			for _, feature := range strings.Fields(fields) {
				switch feature {
				case "report-status", "report-status-v2":
					report = true
					i.ReportV2 = i.ReportV2 || feature == "report-status-v2"
				case "side-band-64k":
					i.SideBand64K = true
				case "atomic":
					i.Atomic = true
				case "push-options":
					i.PushOptions = true
				default:
					if strings.HasPrefix(feature, "object-format=") && feature != "object-format=sha1" {
						return Intent{}, nil, ErrProtocol
					}
				}
			}
			if !report {
				return Intent{}, nil, ErrProtocol
			}
		}
		u, err := parse(line)
		if err != nil || seen[u.Ref] || len(i.Updates) >= 4096 {
			return Intent{}, nil, ErrProtocol
		}
		seen[u.Ref] = true
		i.Updates = append(i.Updates, u)
	}
	if len(i.Updates) == 0 {
		return Intent{}, nil, ErrProtocol
	}
	if i.PushOptions {
		for {
			opt, end, err := read(r)
			if err != nil {
				return Intent{}, nil, err
			}
			if end {
				break
			}
			if len(i.Options) >= 4096 || strings.ContainsAny(opt, "\x00\n") {
				return Intent{}, nil, ErrProtocol
			}
			i.Options = append(i.Options, opt)
		}
	}
	return i, io.MultiReader(&prefix, body), nil
}

// transfer reads a complete bounded section before forwarding it.
func transfer(dst io.Writer, src io.Reader, final bool) (string, error) {
	var buf bytes.Buffer
	var first string
	for count := 0; ; count++ {
		line, end, err := read(src)
		if err != nil {
			return "", err
		}
		if end {
			if count == 0 {
				return "", ErrProtocol
			}
			break
		}
		if count == 0 {
			first = line
		}
		if count >= 4096 || buf.Len()+len(line)+4 > 2<<20 {
			return "", ErrProtocol
		}
		if err := packet(&buf, line); err != nil {
			return "", err
		}
	}
	if final {
		var b [1]byte
		if _, err := io.ReadFull(src, b[:]); err != io.EOF {
			return "", ErrProtocol
		}
	}
	if err := flush(&buf); err != nil {
		return "", err
	}
	_, err := buf.WriteTo(dst)
	return first, err
}

// Relay synchronously transfers the hook exchange. Closing the private socket
// after the final flush is mandatory. No partial status goes to receive-pack.
func Relay(in io.Reader, out io.Writer, c io.ReadWriter) error {
	if _, err := transfer(c, in, false); err != nil {
		return err
	}
	reply, err := transfer(out, c, false)
	if err != nil {
		return err
	}
	if _, err = transfer(c, in, false); err != nil {
		return err
	}
	if strings.Contains(reply, "push-options") {
		// Zero push options is represented by just a flush.
		var b bytes.Buffer
		for count := 0; ; count++ {
			line, end, e := read(in)
			if e != nil {
				return e
			}
			if end {
				break
			}
			if count >= 4096 || b.Len()+len(line)+4 > 1<<20 {
				return ErrProtocol
			}
			if e = packet(&b, line); e != nil {
				return e
			}
		}
		if e := flush(&b); e != nil {
			return e
		}
		if _, e := b.WriteTo(c); e != nil {
			return e
		}
	}
	_, err = transfer(out, c, true)
	return err
}
