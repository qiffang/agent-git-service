package metadb

import (
	"database/sql/driver"
	"errors"
	"io"
	"math"
	"testing"
)

type jobRows struct {
	state, fail              string
	attempts                 int
	gen, delay, first, due   int64
	missing, locked, pending bool
	saves, sets, seeds       int
}

func (j *jobRows) read(q string) (driver.Rows, error) {
	if q == j.fail {
		return nil, io.ErrUnexpectedEOF
	}
	switch q {
	case lockPolicyJob:
		return &row{data: []driver.Value{j.state, int64(j.attempts), j.gen}}, nil
	case lockDue:
		j.locked = !j.missing
		return &row{data: []driver.Value{j.pending, j.due}, done: j.missing}, nil
	case firstDue:
		if !j.locked {
			return nil, errState
		}
		return &row{data: []driver.Value{j.first}, done: j.first == 0}, nil
	}
	return nil, errScope
}
func (j *jobRows) exec(q string, a []driver.NamedValue) (driver.Result, error) {
	if q == j.fail {
		return nil, io.ErrUnexpectedEOF
	}
	switch q {
	case updatePolicyJob:
		if j.fail == "zero" {
			return driver.RowsAffected(0), nil
		}
		j.saves++
		j.state = a[0].Value.(string)
		j.attempts = int(a[1].Value.(int64))
		if j.state == "pending" {
			j.first = a[2].Value.(int64)
			j.delay = j.first - a[3].Value.(int64)
		}
	case ensureWake:
		j.missing = false
		j.seeds++
	case setDue:
		j.sets++
		j.pending = a[0].Value.(bool)
		j.due = a[1].Value.(int64)
	default:
		return nil, errScope
	}
	return driver.RowsAffected(1), nil
}

func TestPolicyResults(t *testing.T) {
	job := policyJob{scope{"t", "ws"}, "policy:op", 3}
	for n, want := range []int64{1000, 2000, 4000, 8000, 16000, 30000, 30000} {
		s, f := fixture(t, "")
		j := &jobRows{state: "pending", attempts: n, gen: 3, missing: true}
		f.job = j
		got, err := s.finishPolicy(t.Context(), job, "pending")
		if err != nil || got != "pending" || j.delay != want || j.attempts != n+1 || j.seeds != 1 || j.sets != 1 || !j.pending || j.due != j.first || f.commits != 1 {
			t.Fatal(n, j, err)
		}
	}
	for _, terminal := range []string{"terminal", "done"} {
		s, f := fixture(t, "")
		j := &jobRows{state: "pending", gen: 3, pending: true, due: 1}
		f.job = j
		for _, result := range []string{terminal, "pending"} {
			got, err := s.finishPolicy(t.Context(), job, result)
			if err != nil || got != terminal || j.saves != 1 || j.sets != 1 || j.pending || j.due != 0 {
				t.Fatal(result, j, err)
			}
		}
	}
}
func TestPolicyResultFailures(t *testing.T) {
	for _, fail := range []string{lockPolicyJob, updatePolicyJob, lockDue, firstDue, setDue, ensureWake, "zero", "gen", "negative", "overflow", "bad state", "bad result"} {
		s, f := fixture(t, "")
		j := &jobRows{state: "pending", gen: 3, fail: fail, missing: true}
		f.job = j
		result := "pending"
		switch fail {
		case "gen":
			j.gen++
		case "negative":
			j.attempts = -1
		case "overflow":
			j.attempts = math.MaxInt32
		case "bad state":
			j.state = "bad"
		case "bad result":
			result = "bad"
		}
		got, err := s.finishPolicy(t.Context(), policyJob{scope{"t", "ws"}, "policy:op", 3}, result)
		if got != "" || err == nil || errors.Is(err, errScope) || f.rollbacks != 1 || f.commits != 0 {
			t.Fatal(fail, got, err)
		}
	}
}
