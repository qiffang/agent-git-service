package gateway

import (
	"bytes"
	"context"
	"io"
	"os"

	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

type pushRunner func(context.Context, native.CGI, *filepipe.Endpoint, adapter.Launch, native.LaunchLimits, *os.File, *os.File, *receive.Gate) error

// bufferCGI reads at most one byte beyond the limit to detect overflow.
func bufferCGI(dst *bytes.Buffer, src io.Reader, limit int64) error {
	if limit <= 0 || limit >= int64(^uint(0)>>1) {
		return ErrProtocol
	}
	n, err := io.Copy(dst, io.LimitReader(src, limit+1))
	if err != nil {
		return err
	}
	if n > limit {
		return ErrProtocol
	}
	return nil
}

func (op *Operation) pushHTTP(ctx context.Context, policy RepositoryPolicy, pool *native.Pool, group native.Group, limits ReadLimits, run pushRunner) error {
	if op == nil || op.mux == nil || op.start.GetScope() == nil || op.start.GetLimits() == nil || pool == nil || group == nil || policy == nil || run == nil || !limits.fits(pool.Reservation(), true) {
		return ErrProtocol
	}
	var session *PushSession
	var report bytes.Buffer
	cgi := &cgiGroup{Group: group}
	err := pool.Run(ctx, op.start.Scope.TenantId, cgi, func(active context.Context) error {
		stop := context.AfterFunc(active, func() { op.mux.cancel(active.Err()) })
		defer stop()
		delivered := make(chan struct{})
		push, e := op.push(active, policy, delivered)
		if e != nil {
			return e
		}
		defer push.Close()
		session = push
		body := push.Body
		length := op.start.HttpRequest.ContentLength
		if length == -1 {
			var buf bytes.Buffer
			if e = bufferCGI(&buf, body, limits.BodyBytes); e != nil {
				return e
			}
			length = int64(buf.Len())
			body = &buf
		}
		req, e := op.cgiRequest(length)
		if e != nil {
			return e
		}
		ep, l, e := op.NativeFiles(active, limits.UID, limits.GID, limits.IDBytes)
		if e != nil {
			return e
		}
		if l.Writable != 1 {
			return ErrProtocol
		}
		// Match cgiHeaders and Gate.Report budgets. Never stream unverified status.
		return op.pipeCGI(active, cgi, body, delivered, func(src io.Reader) error {
			return bufferCGI(&report, src, pushReportBytes)
		}, func(c context.Context, in, out *os.File) error {
			return run(c, req, ep, l, native.LaunchLimits{TmpBytes: limits.TmpBytes, FileDescriptors: pool.Reservation().FileDescriptors}, in, out, push.trusted)
		})
	})
	if err != nil {
		return op.capacityError(err)
	}
	return session.FinishCGI(&report, nil)
}
