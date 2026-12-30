package gateway

import (
	"bufio"
	"bytes"
	"io"
	"strings"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
)

// CGIEnvironment supplies the entire child environment. The launcher
// runs the immutable image's git-http-backend with /repo.git mounted.
// For a chunked request length is measured after bounded private spooling.
func (op *Operation) CGIEnvironment(length int64) ([]string, error) {
	req, err := op.cgiRequest(length)
	if err != nil {
		return nil, err
	}
	return req.Environment(), nil
}

func (op *Operation) cgiRequest(length int64) (native.CGI, error) {
	if op == nil || op.start.GetLimits() == nil {
		return native.CGI{}, ErrProtocol
	}
	r, e := ParseSmart(op.start)
	if e != nil {
		return native.CGI{}, e
	}
	h := op.start.HttpRequest
	if h.ContentLength < -1 || length < 0 || length > op.start.Limits.MaxPushBytes || h.ContentLength >= 0 && h.ContentLength != length || h.HasBody != (length > 0) || r.Discovery != (length == 0) {
		return native.CGI{}, ErrProtocol
	}
	service := r.service()
	protocol := ""
	contentType := false
	for name, values := range h.Headers {
		if !r.Discovery && strings.EqualFold(name, "Content-Type") {
			if contentType || len(values.GetValues()) != 1 || values.Values[0] != "application/x-"+service+"-request" {
				return native.CGI{}, ErrProtocol
			}
			contentType = true
			continue
		}
		if !strings.EqualFold(name, "Git-Protocol") {
			continue
		}
		if protocol != "" || len(values.GetValues()) != 1 {
			return native.CGI{}, ErrProtocol
		}
		protocol = values.Values[0]
		if protocol == "" {
			return native.CGI{}, ErrProtocol
		}
	}
	if !r.Discovery && !contentType {
		return native.CGI{}, ErrProtocol
	}
	req := native.CGI{Receive: r.Receive, Discovery: r.Discovery, Length: length, Protocol: protocol}
	if !req.Valid() {
		return native.CGI{}, ErrProtocol
	}
	return req, nil
}

func (r SmartRequest) service() string {
	if r.Receive {
		return "git-receive-pack"
	}
	return "git-upload-pack"
}

// ForwardCGI streams only discovery and upload-pack. Rebuild outbound
// headers rather than relaying arbitrary CGI headers or diagnostic bodies.
// The caller must verify process exit and hook completion before final EOF.
func (op *Operation) ForwardCGI(src io.Reader) error {
	if op == nil || op.start == nil || op.mux == nil || src == nil {
		return ErrProtocol
	}
	r, e := ParseSmart(op.start)
	if e != nil {
		return e
	}
	// Receive-pack status must be validated against durable publication
	// before sending even the first packet.
	if r.Receive && !r.Discovery {
		return ErrProtocol
	}
	expected := "application/x-" + r.service() + "-result"
	if r.Discovery {
		expected = "application/x-" + r.service() + "-advertisement"
	}
	rd := bufio.NewReaderSize(src, 8192)
	if e := cgiHeaders(rd, expected); e != nil {
		return e
	}
	if e := op.cgiResponse(expected); e != nil {
		return e
	}
	buf := make([]byte, op.mux.frame)
	for {
		n, e := rd.Read(buf)
		if n > 0 {
			if err := op.WriteBody(buf[:n], false); err != nil {
				return err
			}
		}
		if e == io.EOF {
			return nil
		}
		if e != nil {
			return e
		}
	}
}

func cgiHeaders(rd *bufio.Reader, expected string) error {
	seen := false
	remaining := 8192
	for {
		line, e := rd.ReadSlice('\n')
		remaining -= len(line)
		if e != nil || remaining < 0 {
			return ErrProtocol
		}
		line = bytes.TrimSuffix(line[:len(line)-1], []byte("\r"))
		if len(line) == 0 {
			break
		}
		name, value, ok := bytes.Cut(line, []byte(":"))
		if !ok {
			return ErrProtocol
		}
		switch strings.ToLower(string(name)) {
		case "content-type":
			if seen || strings.TrimSpace(string(value)) != expected {
				return ErrProtocol
			}
			seen = true
		case "expires", "pragma", "cache-control":
		default:
			return ErrProtocol
		}
	}
	if !seen {
		return ErrProtocol
	}
	return nil
}
func (op *Operation) cgiResponse(expected string) error {
	return op.Respond(200, map[string]*pb.HeaderValues{"Content-Type": {Values: []string{expected}}, "Cache-Control": {Values: []string{"no-store"}}})
}
