package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

// Retain the existing permission sentinel for Smart HTTP callers. Never
// propagate a backend message or code into the client response.
type bindFailure struct {
	status       int
	createDenied bool
}

func (e bindFailure) Error() string { return os.ErrPermission.Error() }
func (e bindFailure) Unwrap() error { return os.ErrPermission }

func failedBind(code string) error {
	switch code {
	case "ERR_REPO_READ_REQUIRED", "ERR_REPO_NOT_FOUND", "ERR_REPO_OUT_OF_SCOPE":
		return bindFailure{status: 404, createDenied: code == "ERR_REPO_READ_REQUIRED"}
	case "ERR_REPO_WRITE_REQUIRED", "ERR_REPO_CREATE_REQUIRED", "ERR_WORKSPACE_READ_ONLY", "ERR_REPO_FROZEN", "ERR_AUTH_EPOCH_MISMATCH", "ERR_PACKED_REFS_UNSUPPORTED":
		return bindFailure{status: 403}
	case "ERR_REPO_WRITE_BUSY":
		return bindFailure{status: 409}
	default:
		return bindFailure{status: 503, createDenied: code == "ERR_PERMISSION_DENIED" || code == "ERR_SESSION_READ_ONLY"}
	}
}

func CreateStatus(err error) int {
	var failure bindFailure
	if errors.As(err, &failure) && failure.createDenied {
		return 403
	}
	return RESTStatus(err)
}

func RESTStatus(err error) int {
	var failure bindFailure
	switch {
	case errors.As(err, &failure):
		return failure.status
	case errors.Is(err, ErrNotFound):
		return 404
	case errors.Is(err, ErrDenied):
		return 403
	case errors.Is(err, ErrNotImplemented):
		return 501
	case errors.Is(err, context.DeadlineExceeded):
		return 504
	default:
		return 503
	}
}

// RespondREST emits only fixed status text for errors, including errors
// discovered after SessionStarted. Encode before committing the headers.
func (op *Operation) RespondREST(status int, value any) error {
	if status == http.StatusNoContent {
		if err := op.Respond(status, nil); err != nil {
			return err
		}
		return op.WriteBody(nil, true)
	}
	if status >= 400 {
		text := http.StatusText(status)
		value = map[string]string{"error": text, "message": text}
	}
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if err = op.Respond(status, map[string]*pb.HeaderValues{"Content-Type": {Values: []string{"application/json; charset=utf-8"}}}); err != nil {
		return err
	}
	return op.WriteBody(data, true)
}
