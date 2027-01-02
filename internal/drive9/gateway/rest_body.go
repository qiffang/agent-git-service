package gateway

import (
	"encoding/json"
	"io"
)

// ReadRESTBody validates framing and JSON syntax. Field validation belongs
// to the route handler. Only the initial four chunks can already be in flight.
func (op *Operation) ReadRESTBody() ([]byte, int, error) {
	h := op.start.HttpRequest
	r, err := ParseREST(h.Method, h.Path)
	if err != nil {
		return nil, 0, err
	}
	limit, overflow := 64<<10, 413
	switch h.Method {
	case "DELETE":
		limit, overflow = 0, 400
	case "POST", "PUT", "PATCH":
		if r.Route == "POST "+repoPath+"/pulls" {
			limit = 256 << 10
		}
	default:
		return nil, 0, ErrProtocol
	}
	if h.ContentLength > int64(limit) {
		return nil, overflow, nil
	}
	buf := make([]byte, limit+1)
	size := 0
	for {
		n, e := op.mux.read(buf[size:], true)
		size += n
		if e != nil && e != io.EOF {
			return nil, 0, e
		}
		if size > limit {
			return nil, overflow, nil
		}
		if e == io.EOF {
			break
		}
	}
	if size == 0 && r.Route == "PUT "+repoPath+"/pulls/{number}/merge" {
		return []byte("{}"), 0, nil
	}
	if limit > 0 && !json.Valid(buf[:size]) {
		return nil, 400, nil
	}
	return buf[:size], 0, nil
}
