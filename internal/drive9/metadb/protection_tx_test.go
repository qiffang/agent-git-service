package metadb

import (
	"errors"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"strings"
	"testing"
)

func TestCommitProtection(t *testing.T) {
	for _, failure := range []string{"absent", "replace", "delete", "missing", "deleted", "skew", "stale pin", "conflict", "archived", "disabled", "partial", putPending, advanceSession, putProtection, replaceProtection, deleteProtection, setDue, seedWake} {
		t.Run(failure, func(t *testing.T) {
			s, f := fixture(t, failure)
			p := &protectionRow{}
			if failure == "delete" || failure == deleteProtection {
				p = nil
			}
			target := readTarget{1, 1, "gs1", "demo"}
			st := ownerStart()
			st.SessionId = strings.Repeat("A", 64)
			err := s.commitProtection(t.Context(), st, 7, target, "main", p)
			switch failure {
			case "absent", "replace", "delete":
				if err != nil || f.commits != 1 || f.updates != 16 || f.records != 1 {
					t.Fatal(err, f)
				}
			default:
				if err == nil || f.rollbacks != 1 || f.commits != 0 {
					t.Fatal(err, f)
				}
			}
		})
	}
	s, f := fixture(t, "absent")
	if err := s.commitProtection(t.Context(), ownerStart(), 7, readTarget{1, 1, "gs1", "demo"}, "main", nil); !errors.Is(err, gateway.ErrNotFound) || f.rollbacks != 1 || f.updates != 0 {
		t.Fatal(err, f)
	}
}

func TestDeleteProtectionRestrictedRepo(t *testing.T) {
	for _, mode := range []string{"archived", "disabled", "absent archived", "absent disabled"} {
		s, f := fixture(t, mode)
		err := s.commitProtection(t.Context(), ownerStart(), 7, readTarget{1, 1, "gs1", "demo"}, "main", nil)
		if !errors.Is(err, gateway.ErrDenied) || f.rollbacks != 1 || f.updates != 0 {
			t.Fatal(mode, err)
		}
	}
}
