package receive

import (
	"bytes"
	"io"
	"strings"
)

// Freeze parses the commands and options of a decompressed receive-pack
// body. Only the bounded prefix is retained; the pack is streamed unmodified.
func Freeze(body io.Reader) (Intent, io.Reader, error) {
	var prefix bytes.Buffer
	r := io.TeeReader(io.LimitReader(body, 1<<20), &prefix)
	var i Intent
	var options bool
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
			cmd, fields, found := strings.Cut(line, "\x00")
			if !found {
				return Intent{}, nil, ErrProtocol
			}
			line = cmd
			report := false
			for _, feature := range strings.Fields(fields) {
				switch feature {
				case "report-status", "report-status-v2":
					report = true
				case "atomic":
					i.Atomic = true
				case "push-options":
					options = true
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
		if err != nil || len(i.Updates) >= 4096 {
			return Intent{}, nil, ErrProtocol
		}
		i.Updates = append(i.Updates, u)
	}
	if len(i.Updates) == 0 {
		return Intent{}, nil, ErrProtocol
	}
	if options {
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

// Relay copies exactly the negotiation and final response sections. A
// disconnect after negotiation alone must never be a successful hook exit.
func Relay(dst io.Writer, src io.Reader) error {
	for section := 0; section < 2; section++ {
		count := 0
		for {
			line, end, err := read(src)
			if err != nil {
				return err
			}
			if end {
				break
			}
			count++
			if count > 4096 {
				return ErrProtocol
			}
			if err = packet(dst, line); err != nil {
				return err
			}
		}
		if count == 0 {
			return ErrProtocol
		}
		if err := flush(dst); err != nil {
			return err
		}
	}
	return nil
}
