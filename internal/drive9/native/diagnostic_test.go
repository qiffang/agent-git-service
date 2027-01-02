package native

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"syscall"
	"testing"
)

func TestDiagnostic(t *testing.T) {
	for _, tc := range []struct {
		err         error
		stage, want string
	}{
		{errors.Join(atStage("cgroup.mkdir", fmt.Errorf("private-path: %w", syscall.EROFS)), ErrResidual), "cgroup.mkdir", "errno=30 "},
		{atStage("fuse.open", syscall.ENOENT), "fuse.open", "errno=2 "},
		{fmt.Errorf("private-token: %w", context.Canceled), "", "canceled"},
		{errors.New("private-dsn"), "", "*errors.errorString"},
	} {
		stage, reason := Diagnostic(tc.err)
		if stage != tc.stage || !strings.HasPrefix(reason, tc.want) || strings.Contains(reason, "private") {
			t.Fatalf("unexpected diagnostic %q %q", stage, reason)
		}
	}
}
