package native

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
)

func checkLeafMembers(raw string, initPID, adapterPID, parentPID int) error {
	members := make(map[int]bool)
	for _, s := range strings.Fields(raw) {
		pid, err := strconv.Atoi(s)
		if err != nil || pid <= 0 {
			return errors.New("invalid cgroup PID")
		}
		members[pid] = true
	}
	if len(members) < 3 || initPID == adapterPID || !members[initPID] || !members[adapterPID] || members[parentPID] {
		return fmt.Errorf("unexpected cgroup membership for init %d adapter %d: %v", initPID, adapterPID, members)
	}
	return nil
}
func TestLeafMembers(t *testing.T) {
	if err := checkLeafMembers("4\n3\n2\n", 2, 3, 1); err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"", "2 3", "2 3 3", "2 3 4 1", "2 4 5", "3 4 5", "2 3 0", "2 3 x"} {
		if checkLeafMembers(s, 2, 3, 1) == nil {
			t.Fatal(s)
		}
	}
	if checkLeafMembers("2 3 4", 2, 2, 1) == nil {
		t.Fatal("duplicate helper")
	}
}
