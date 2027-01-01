package native

import (
	"context"
	"errors"
	"fmt"
	"io"
	"syscall"
)

type stageError struct {
	stage string
	err   error
}

func (e *stageError) Error() string { return e.stage + ": " + e.err.Error() }
func (e *stageError) Unwrap() error { return e.err }

func atStage(stage string, err error) error {
	if err == nil {
		return nil
	}
	return &stageError{stage, err}
}

// Diagnostic never formats an arbitrary error: it may contain a DSN,
// request data, filesystem paths or a remote peer's status message.
func Diagnostic(err error) (stage, reason string) {
	var failure *stageError
	if errors.As(err, &failure) {
		stage = failure.stage
		err = failure.err
	}
	var errno syscall.Errno
	switch {
	case errors.As(err, &errno):
		reason = fmt.Sprintf("errno=%d (%s)", uint64(errno), errno.Error())
	case errors.Is(err, context.DeadlineExceeded):
		reason = "timeout"
	case errors.Is(err, context.Canceled):
		reason = "canceled"
	case errors.Is(err, ErrResidual):
		reason = "cleanup unconfirmed"
	case errors.Is(err, ErrUnavailable):
		reason = "unavailable"
	case errors.Is(err, io.EOF):
		reason = "EOF"
	default:
		reason = fmt.Sprintf("%T", err)
	}
	return
}
