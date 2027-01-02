package metadb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"google.golang.org/grpc"
)

func TestPolicyPolling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &Store{wakeCh: make(chan struct{}, 1)}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var calls atomic.Int32
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.pollPolicies(ctx, time.Second, func(pass context.Context) {
				calls.Add(1)
				if calls.Load() == 2 {
					<-pass.Done()
				}
			})
		}()
		synctest.Wait()
		s.wakeCh <- struct{}{}
		synctest.Wait()
		if calls.Load() != 1 {
			t.Fatal(calls.Load())
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if calls.Load() != 2 {
			t.Fatal(calls.Load())
		}
		s.wakeCh <- struct{}{}
		time.Sleep(2 * time.Second)
		cancel()
		<-done
		if calls.Load() != 2 {
			t.Fatal(calls.Load())
		}
	})
}

type retryClient struct {
	pb.Drive9GitBackendClient
	calls int
	mode  string
	stop  context.CancelFunc
}

func (c *retryClient) CoordinateAuthEpoch(ctx context.Context, req *pb.CoordinateAuthEpochRequest, _ ...grpc.CallOption) (*pb.CoordinateAuthEpochResponse, error) {
	c.calls++
	switch c.mode {
	case "slow":
		<-ctx.Done()
		return nil, ctx.Err()
	case "shutdown":
		c.stop()
		return nil, ctx.Err()
	case "deleted":
		return &pb.CoordinateAuthEpochResponse{FsDeleted: true}, nil
	}
	return &pb.CoordinateAuthEpochResponse{DataAuthEpoch: 2}, nil
}

func TestRetryPolicies(t *testing.T) {
	for _, mode := range []string{"done", "deleted", "slow", "shutdown", updatePolicyJob} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, f := fixture(t, "")
				j := &jobRows{state: "pending", gen: 3, fail: mode}
				f.job = j
				ctx, stop := context.WithCancel(t.Context())
				defer stop()
				dispatch, cancel := context.WithTimeout(ctx, 8*time.Second)
				defer cancel()
				c := &retryClient{mode: mode, stop: stop}
				job := policyJob{scope{"t", "ws"}, "policy:op", 3}
				jobs := []policyJob{job, {job.k, "policy:other", 3}}
				if mode == "deleted" || mode == "done" {
					jobs = jobs[:1]
				}
				if mode == "slow" {
					time.Sleep(7 * time.Second)
				}
				s.retryPolicies(ctx, dispatch, jobs, &gateway.Server{}, c)
				if c.calls != 1 {
					t.Fatal(c.calls)
				}
				switch mode {
				case "done":
					if j.state != "done" || f.commits != 1 {
						t.Fatal(j)
					}
				case "deleted":
					if j.state != "terminal" || f.commits != 1 {
						t.Fatal(j)
					}
				case "slow":
					if dispatch.Err() == nil || j.delay != 1000 || f.commits != 1 {
						t.Fatal(j)
					}
				case "shutdown":
					if f.prepares != 0 {
						t.Fatal("save after shutdown")
					}
				case updatePolicyJob:
					if f.rollbacks != 1 || j.state != "pending" {
						t.Fatal(j)
					}
				}
			})
		})
	}
}

type wakeRows []wakeKey

func (*wakeRows) Columns() []string { return []string{"tenant_id", "fs_id", "next_due"} }
func (*wakeRows) Close() error      { return nil }
func (r *wakeRows) Next(v []driver.Value) error {
	if len(*r) == 0 {
		return io.EOF
	}
	w := (*r)[0]
	*r = (*r)[1:]
	v[0], v[1], v[2] = w.tenant, w.fs, w.due
	return nil
}

func (f *fake) wakePage(q string, args []driver.NamedValue) *wakeRows {
	var rows wakeRows
	due := args[1].Value.(int64)
	for _, w := range f.wakes {
		if int64(bucketFor(w.scope)) != args[0].Value {
			continue
		}
		var match bool
		switch q {
		case dueWakeSameTenant:
			match = w.due == due && w.tenant == args[2].Value && w.fs > args[3].Value.(string)
		case dueWakeSameDue:
			match = w.due == due && w.tenant > args[2].Value.(string)
		case dueWakeAfterDue:
			match = w.due > due && w.due <= args[2].Value.(int64)
		default:
			f.t.Fatal(q)
		}
		if match {
			rows = append(rows, w)
		}
		if len(rows) == 32 {
			break
		}
	}
	return &rows
}

func TestPolicyCursor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, f := fixture(t, "")
		wake := &fake{t: t}
		s.scheduler = sql.OpenDB(wakeConnector{wake})
		for i := 0; len(wake.wakes) < 35; i++ {
			w := wakeKey{scope{"a", fmt.Sprintf("ws%06d", i)}, 100}
			switch len(wake.wakes) {
			case 33:
				w.tenant = "b"
			case 34:
				w.due++
			}
			if bucketFor(w.scope) == 0 {
				wake.wakes = append(wake.wakes, w)
			}
		}
		var c policyCursor
		visited := 0
		for round := 0; round < 18; round++ {
			dispatch, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			c.scan(dispatch, s.dueWorkspaces, func(k scope) {
				if visited >= 35 || k != wake.wakes[visited].scope {
					t.Fatalf("visit %d: %v", visited, k)
				}
				f.job = &jobRows{state: "pending", gen: 3}
				backend := &retryClient{}
				if visited < 32 {
					f.job.fail = updatePolicyJob
				}
				if visited < 2 {
					backend.mode = "slow"
				}
				jobs := []policyJob{{k, "policy:op", 3}, {k, "policy:two", 3}}
				if visited >= 32 {
					jobs = jobs[:1]
				}
				s.retryPolicies(t.Context(), dispatch, jobs, &gateway.Server{}, backend)
				if backend.calls != 1 || (f.job.state == "done") != (visited >= 32) {
					t.Fatal(visited, f.job, backend.calls)
				}
				visited++
			})
			cancel()
			if round == 0 && (visited != 2 || c.next != 1 || c.last[0] != wake.wakes[1]) {
				t.Fatal(visited, c)
			}
			if round == 8 && (visited != 34 || c.last[0] != wake.wakes[33]) {
				t.Fatal(visited, c)
			}
			if visited == 35 {
				break
			}
		}
		if visited != 35 || c.last[0].tenant != "" || f.rollbacks != 32 {
			t.Fatal(visited, c.last[0], f.rollbacks)
		}
	})
}
