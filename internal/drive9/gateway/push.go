package gateway

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"slices"

	"github.com/go-git/go-billy/v5"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

type PushSession struct {
	operation *Operation
	trusted   *receive.Gate
	Body      io.Reader
	Gate      *receive.Gate
	Files     billy.Filesystem
	io.Closer
}

// Push validates the decompressed prefix before permitting native receive-pack.
// The returned reader replays that prefix and streams the remaining pack.
func (op *Operation) Push(ctx context.Context, policy RepositoryPolicy) (*PushSession, error) {
	return op.push(ctx, policy, nil)
}

func (op *Operation) push(ctx context.Context, policy RepositoryPolicy, delivered <-chan struct{}) (*PushSession, error) {
	if op == nil || op.start == nil || op.mux == nil {
		return nil, ErrProtocol
	}
	route, e := ParseSmart(op.start)
	if e != nil || !route.Receive || route.Discovery {
		return nil, ErrProtocol
	}
	expected := op.start.PushIntent
	if expected == nil || op.start.HttpRequest.Method != "POST" || ctx.Err() != nil {
		return nil, ErrProtocol
	}
	i, body, e := receive.Freeze(op)
	if e != nil {
		return nil, e
	}
	if !matches(i, expected) {
		return nil, ErrProtocol
	}
	r, _, e := op.bindResolved(ctx, policy, pb.RepoSlot_REPO_SLOT_PRIMARY)
	if e != nil {
		return nil, e
	}
	if !r.writable {
		r.Close()
		return nil, ErrProtocol
	}
	gate, e := receive.New(i, func(c context.Context, req receive.Intent) (map[string]bool, error) {
		if delivered != nil {
			select {
			case <-delivered:
			case <-c.Done():
				return nil, c.Err()
			case <-op.mux.ctx.Done():
				return nil, context.Cause(op.mux.ctx)
			}
		}
		return r.publish(c, req, "proc_receive")
	})
	if e != nil {
		r.Close()
		return nil, e
	}
	return &PushSession{operation: op, trusted: gate, Body: body, Gate: gate, Files: r.fs, Closer: r}, nil
}

func matches(i receive.Intent, f *pb.FrozenPushIntent) bool {
	if i.Atomic != f.Atomic || i.PushOptions != f.HasPushOptions || i.ReportV2 != f.ReportStatusV2 || !slices.Equal(i.ShallowOIDs, f.ShallowOids) || len(i.Options) != len(f.PushOptions) || len(i.Updates) != len(f.Refs) {
		return false
	}
	for j, o := range i.Options {
		if o != string(f.PushOptions[j]) {
			return false
		}
	}
	for j, u := range i.Updates {
		ref := f.Refs[j]
		if ref == nil || u.Ref != ref.RefName || u.Old != ref.OldOid || u.New != ref.NewOid {
			return false
		}
	}
	return true
}

// FinishCGI takes bounded, privately spooled stdout after the execution
// group exits. A failed process or hook must be passed as executionErr.
// The publication gate is always the one created for this operation.
func (p *PushSession) FinishCGI(src io.Reader, executionErr error) error {
	if executionErr != nil {
		return executionErr
	}
	if p == nil || p.operation == nil || p.trusted == nil || src == nil {
		return ErrProtocol
	}
	op := p.operation
	r, e := ParseSmart(op.start)
	if e != nil || !r.Receive || r.Discovery {
		return ErrProtocol
	}
	rd := bufio.NewReaderSize(src, 8192)
	const mime = "application/x-git-receive-pack-result"
	if e = cgiHeaders(rd, mime); e != nil {
		return e
	}
	report, e := p.trusted.Report(rd)
	if e != nil {
		slog.Error("Drive9 receive-pack publication could not be verified", "error", e)
		return e
	}
	if e = op.cgiResponse(mime); e != nil {
		return e
	}
	return op.WriteBody(report, true)
}
