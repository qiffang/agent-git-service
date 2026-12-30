package filepipe

import (
	"context"
	"errors"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type files struct{ calls atomic.Int32 }

func (f *files) Call(ctx context.Context, q *pb.FsRequest) (*pb.FsResponse, error) {
	f.calls.Add(1)
	if q.ReqSeq != 0 || q.GetStat() == nil {
		return nil, ErrPipe
	}
	return &pb.FsResponse{ReqSeq: 77, MutSeq: 5, Message: "private", Data: []byte(q.GetStat().RelPath)}, nil
}
func stat(path string) *pb.FsRequest {
	return &pb.FsRequest{Op: &pb.FsRequest_Stat{Stat: &pb.FsStatOp{RelPath: path}}}
}
func testPipe(t *testing.T) (context.Context, *Endpoint, Ticket, *files, net.Conn, <-chan error) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	t.Cleanup(cancel)
	f := new(files)
	p, ticket, e := New(f)
	if e != nil {
		t.Fatal(e)
	}
	l, r := net.Pipe()
	t.Cleanup(func() { r.Close() })
	done := make(chan error, 1)
	go func() { done <- p.Serve(ctx, l) }()
	return ctx, p, ticket, f, r, done
}
func TestExchange(t *testing.T) {
	ctx, p, ticket, f, r, done := testPipe(t)
	c, e := Connect(r, ticket)
	if e != nil {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	for _, name := range []string{"HEAD", "config", "refs/heads/main"} {
		wg.Go(func() {
			res, e := c.Call(ctx, stat(name))
			if e != nil || res.ReqSeq != 0 || res.MutSeq != 0 || res.Message != "" || string(res.Data) != name {
				t.Error(res, e)
			}
		})
	}
	wg.Wait()
	c.Close()
	if e := <-done; !errors.Is(e, io.EOF) || f.calls.Load() != 3 {
		t.Fatal(e)
	}
	a, b := net.Pipe()
	defer b.Close()
	if p.Serve(ctx, a) != ErrPipe {
		t.Fatal("reused")
	}
}
func TestAdapterCannotSelectRepositoryOrPublish(t *testing.T) {
	for _, tc := range []string{"ticket", "sequence", "slot", "mutation", "publish", "result", "import", "repair", "head", "oversize"} {
		t.Run(tc, func(t *testing.T) {
			_, _, ticket, f, c, done := testPipe(t)
			if tc == "ticket" {
				ticket[0] ^= 1
			}
			if _, e := c.Write(ticket[:]); e != nil {
				t.Fatal(e)
			}
			q := stat("a")
			q.ReqSeq = 1
			switch tc {
			case "sequence":
				q.ReqSeq = 2
			case "slot":
				q.Slot = 1
			case "mutation":
				q.MutSeq = 1
			case "publish":
				q.Op = &pb.FsRequest_PublishRefs{PublishRefs: &pb.FsPublishRefsOp{}}
			case "head":
				q.Op = &pb.FsRequest_SetHead{SetHead: &pb.FsSetHeadOp{}}
			case "result":
				q.Op = &pb.FsRequest_Result{Result: &pb.FsResultOp{}}
			case "repair":
				q.Op = &pb.FsRequest_RepairLocks{RepairLocks: &pb.FsRepairLocksOp{}}
			case "import":
				q.Op = &pb.FsRequest_ImportApprovedObjects{ImportApprovedObjects: &pb.FsImportApprovedObjectsOp{}}
			}
			if tc == "oversize" {
				_, _ = c.Write([]byte{0, 8, 0, 1})
			} else if tc != "ticket" {
				if e := write(c, q); e != nil {
					t.Fatal(e)
				}
			}
			if e := <-done; !errors.Is(e, ErrPipe) || f.calls.Load() != 0 {
				t.Fatal(e)
			}
		})
	}
}
func TestClientInterrupt(t *testing.T) {
	for _, badSeq := range []bool{false, true} {
		a, b := net.Pipe()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		c, _ := Connect(a, Ticket{1})
		done := make(chan error, 1)
		go func() { _, e := c.Call(ctx, stat("HEAD")); done <- e }()
		var ticket Ticket
		if _, e := io.ReadFull(b, ticket[:]); e != nil {
			t.Fatal(e)
		}
		if badSeq {
			var q pb.FsRequest
			if e := read(b, &q); e != nil {
				t.Fatal(e)
			}
			if e := write(b, &pb.FsResponse{ReqSeq: 2}); e != nil {
				t.Fatal(e)
			}
		} else {
			cancel()
		}
		if e := <-done; e == nil {
			t.Fatal("accepted")
		}
		cancel()
		b.Close()
	}
}

func TestInvalidLocalRequest(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	c, _ := Connect(a, Ticket{1})
	for _, q := range []*pb.FsRequest{nil, {}, {Op: (*pb.FsRequest_Stat)(nil)}, {Op: &pb.FsRequest_Stat{}}, stat(string(make([]byte, maxFrame)))} {
		if _, err := c.Call(t.Context(), q); err != ErrPipe {
			t.Fatal(err)
		}
	}
}

type responder struct{ result *pb.FsResponse }

func (r responder) Call(context.Context, *pb.FsRequest) (*pb.FsResponse, error) { return r.result, nil }
func TestInvalidRemoteReply(t *testing.T) {
	for _, r := range []*pb.FsResponse{nil, {Data: make([]byte, maxFrame)}, {RefStatuses: []*pb.RefPublishStatus{{}}}, {Outcome: 1}, {RepairedOperations: 1}, {ImportedObjects: 1}} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		p, ticket, _ := New(responder{r})
		a, b := net.Pipe()
		done := make(chan error, 1)
		go func() { done <- p.Serve(ctx, a) }()
		c, _ := Connect(b, ticket)
		if res, err := c.Call(ctx, stat("HEAD")); err == nil || res != nil {
			t.Fatal("invalid response accepted")
		}
		if err := <-done; err != ErrPipe {
			t.Fatal(err)
		}
		cancel()
		c.Close()
	}
}
