package metadb

import (
	"database/sql"
	"testing"
)

func TestPolicyQueue(t *testing.T) {
	s, f := fixture(t, "")
	s.scheduler = sql.OpenDB(wakeConnector{f})
	k := scope{"t", "ws"}
	bucket := uint8(bucketFor(k))
	keys, err := s.dueWorkspaces(t.Context(), bucket, 99, wakeKey{})
	if err != nil || len(keys) != 1 || keys[0].scope != k {
		t.Fatal(keys, err)
	}
	if _, err := s.dueWorkspaces(t.Context(), bucket^1, 99, wakeKey{}); err != errState {
		t.Fatal(err)
	}
	jobs, err := s.duePolicies(t.Context(), k, 99)
	if err != nil || len(jobs) != 1 || jobs[0] != (policyJob{k, "policy:op", 3}) {
		t.Fatal(jobs, err)
	}
	f.fail = "invalid job"
	if jobs, err := s.duePolicies(t.Context(), k, 99); err != errState || jobs != nil {
		t.Fatal(jobs, err)
	}
}
