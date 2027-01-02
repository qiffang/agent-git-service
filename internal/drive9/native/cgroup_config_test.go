package native

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func testCgroupParent(t *testing.T) string {
	t.Helper()
	path, configured := os.LookupEnv("AGS_TEST_CGROUP_PARENT")
	if !configured {
		t.Skip("requires an exclusively delegated cgroup v2 test parent")
	}
	if path == "" {
		t.Fatal("empty cgroup parent")
	}
	return path
}

func TestCgroupParentConfig(t *testing.T) {
	if os.Getenv("AGS_CONFIG_PROBE") == "1" {
		if testCgroupParent(t) != "/fixture" {
			t.Fatal("unexpected parent")
		}
		return
	}
	for _, tc := range []struct {
		name, setting, want string
		fail                bool
	}{
		{"unset", "", "--- SKIP: TestCgroupParentConfig", false},
		{"empty", "AGS_TEST_CGROUP_PARENT=", "empty cgroup parent", true},
		{"configured", "AGS_TEST_CGROUP_PARENT=/fixture", "--- PASS: TestCgroupParentConfig", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.v", "-test.run=^TestCgroupParentConfig$")
			cmd.Env = []string{"AGS_CONFIG_PROBE=1"}
			if tc.setting != "" {
				cmd.Env = append(cmd.Env, tc.setting)
			}
			out, err := cmd.CombinedOutput()
			if ctx.Err() != nil || (err != nil) != tc.fail || !strings.Contains(string(out), tc.want) {
				t.Fatalf("%v: %s", err, out)
			}
		})
	}
}
