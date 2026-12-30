package gateway

import (
	"bufio"
	"bytes"
	"io"
	"strconv"
	"strings"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

// CGIEnvironment supplies the entire child environment. The launcher
// runs the immutable image's git-http-backend with /repo.git mounted.
// For a chunked request length is measured after bounded private spooling.
func (op *Operation) CGIEnvironment(length int64) ([]string, error) {
	if op == nil || op.start.GetLimits() == nil {
		return nil, ErrProtocol
	}
	r, e := ParseSmart(op.start)
	if e != nil {
		return nil, e
	}
	h := op.start.HttpRequest
	if h.ContentLength < -1 || length < 0 || length > op.start.Limits.MaxPushBytes || h.ContentLength >= 0 && h.ContentLength != length || h.HasBody != (length > 0) || r.Discovery != (length == 0) {
		return nil, ErrProtocol
	}
	service := r.service()
	action := service
	query := ""
	if r.Discovery {
		action = "info/refs"
		query = "service=" + service
	}
	env := []string{
		"PATH=/usr/bin:/bin", "HOME=/tmp", "TMPDIR=/tmp", "LC_ALL=C",
		"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_TERMINAL_PROMPT=0",
		"GIT_PROJECT_ROOT=/", "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=git",
		"REQUEST_METHOD=" + h.Method, "PATH_INFO=/repo.git/" + action, "QUERY_STRING=" + query,
		"GIT_CONFIG_COUNT=10", "GIT_CONFIG_KEY_0=core.hooksPath", "GIT_CONFIG_VALUE_0=/usr/libexec/ags-hooks",
		"GIT_CONFIG_KEY_1=receive.procReceiveRefs", "GIT_CONFIG_VALUE_1=",
		"GIT_CONFIG_KEY_2=receive.advertisePushOptions", "GIT_CONFIG_VALUE_2=true",
		"GIT_CONFIG_KEY_3=receive.autogc", "GIT_CONFIG_VALUE_3=false",
		"GIT_CONFIG_KEY_4=receive.procReceiveRefs", "GIT_CONFIG_VALUE_4=refs/",
		"GIT_CONFIG_KEY_5=http.receivepack", "GIT_CONFIG_VALUE_5=" + strconv.FormatBool(r.Receive),
		"GIT_CONFIG_KEY_6=http.uploadpack", "GIT_CONFIG_VALUE_6=true",
		"GIT_CONFIG_KEY_7=gc.auto", "GIT_CONFIG_VALUE_7=0",
		"GIT_CONFIG_KEY_8=uploadpack.allowAnySHA1InWant", "GIT_CONFIG_VALUE_8=false",
		"GIT_CONFIG_KEY_9=core.fsmonitor", "GIT_CONFIG_VALUE_9=false",
	}
	if !r.Discovery {
		env = append(env, "CONTENT_TYPE=application/x-"+service+"-request", "CONTENT_LENGTH="+strconv.FormatInt(length, 10))
	}
	protocol := ""
	contentType := false
	for name, values := range h.Headers {
		if !r.Discovery && strings.EqualFold(name, "Content-Type") {
			if contentType || len(values.GetValues()) != 1 || values.Values[0] != "application/x-"+service+"-request" {
				return nil, ErrProtocol
			}
			contentType = true
			continue
		}
		if !strings.EqualFold(name, "Git-Protocol") {
			continue
		}
		if protocol != "" || len(values.GetValues()) != 1 {
			return nil, ErrProtocol
		}
		protocol = values.Values[0]
		// Git negotiates colon-separated extra parameters, including
		// extensions that this gateway does not know about.
		if len(protocol) == 0 || len(protocol) > 8192 {
			return nil, ErrProtocol
		}
		for i := 0; i < len(protocol); i++ {
			if protocol[i] < 0x20 || protocol[i] >= 0x7f {
				return nil, ErrProtocol
			}
		}
	}
	if !r.Discovery && !contentType {
		return nil, ErrProtocol
	}
	if protocol != "" {
		env = append(env, "HTTP_GIT_PROTOCOL="+protocol)
	}
	return env, nil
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
