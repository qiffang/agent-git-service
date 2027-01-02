package gateway

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"os"
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/cache"
	"github.com/go-git/go-git/v5/plumbing/format/packfile"
	"github.com/go-git/go-git/v5/plumbing/format/pktline"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp/capability"
	"github.com/go-git/go-git/v5/storage/filesystem"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
)

type chunkWriter struct{ op *Operation }

func (w chunkWriter) Write(p []byte) (int, error) {
	if e := w.op.WriteBody(p, false); e != nil {
		return 0, e
	}
	return len(p), nil
}

// GoHTTP serves smart HTTP on a bound Drive9 filesystem. No external Git
// process, local repository or mount participates in the request.
func (op *Operation) GoHTTP(ctx context.Context, policy RepositoryPolicy, pool *native.Pool, group native.Group, limits ReadLimits, open ReadBinding) error {
	if op == nil || op.mux == nil || op.start.GetScope() == nil || op.start.GetLimits() == nil || pool == nil || group == nil || policy == nil || open == nil || !limits.fits(pool.Reservation(), true) {
		return ErrProtocol
	}
	route, err := ParseSmart(op.start)
	if err != nil {
		return err
	}
	push := route.Receive && !route.Discovery
	if push != (op.start.PushIntent != nil) {
		return ErrProtocol
	}
	var refusal bindFailure
	err = pool.Run(ctx, op.start.Scope.TenantId, group, func(active context.Context) error {
		stop := context.AfterFunc(active, func() { op.mux.cancel(active.Err()) })
		defer stop()
		var e error
		if push {
			e = op.goPush(active, policy, min(limits.BodyBytes, 64<<20))
		} else {
			e = op.goRead(active, route, open, min(limits.BodyBytes, 1<<20))
		}
		if errors.As(e, &refusal) {
			return nil
		}
		return e
	})
	if err != nil {
		return op.capacityError(err)
	}
	if refusal.status != 0 {
		return op.RespondREST(refusal.status, nil)
	}
	return op.WriteBody(nil, true)
}

func (op *Operation) goRead(ctx context.Context, route SmartRequest, open ReadBinding, limit int64) (err error) {
	if route.Discovery {
		if _, err = op.cgiRequest(0); err != nil {
			return err
		}
	}
	closer, err := open(ctx)
	if err != nil {
		return err
	}
	if closer == nil {
		return ErrProtocol
	}
	defer func() { err = errors.Join(err, closer.Close()) }()
	op.mux.bindMu.Lock()
	r := op.mux.bound[pb.RepoSlot_REPO_SLOT_PRIMARY]
	op.mux.bindMu.Unlock()
	if r == nil || r.fs == nil || r.writable {
		return ErrProtocol
	}
	store := filesystem.NewStorage(r.fs, cache.NewObjectLRUDefault())
	ad := packp.NewAdvRefs()
	if err = advertiseRefs(ctx, r, store, ad); err != nil {
		return err
	}
	head, err := store.Reference(plumbing.HEAD)
	if err != nil {
		return err
	}
	if !route.Receive && head.Type() == plumbing.SymbolicReference {
		if err = ad.AddReference(head); err != nil {
			return err
		}
		if h, ok := ad.References[head.Target().String()]; ok {
			ad.Head = &h
		}
	}
	if route.Discovery {
		ad.Prefix = [][]byte{[]byte("# service=" + route.service()), pktline.Flush}
		caps := []capability.Capability{capability.OFSDelta}
		if !route.Receive {
			caps = append(caps, capability.Shallow)
		} else {
			caps = append(caps, capability.ReportStatus, capability.Atomic, capability.DeleteRefs, capability.PushOptions)
		}
		for _, c := range caps {
			if err = ad.Capabilities.Set(c); err != nil {
				return err
			}
		}
		if err = op.cgiResponse("application/x-" + route.service() + "-advertisement"); err != nil {
			return err
		}
		return ad.Encode(chunkWriter{op})
	}
	return op.uploadPack(ctx, store, ad, limit)
}

// Drive9 binds loose refs. Avoid loading an unbounded directory before enforcing the limit.
func advertiseRefs(ctx context.Context, r *repository, store *filesystem.Storage, ad *packp.AdvRefs) error {
	scanned := 0
	var walk func(string, int) error
	walk = func(dir string, depth int) error {
		if depth > 16 {
			return ErrProtocol
		}
		return r.fs.VisitDir(dir, func(entry os.FileInfo) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			scanned++
			if scanned > 4096 {
				return ErrProtocol
			}
			name := dir + "/" + entry.Name()
			if entry.IsDir() {
				return walk(name, depth+1)
			}
			if !entry.Mode().IsRegular() || plumbing.ReferenceName(name).Validate() != nil {
				return ErrProtocol
			}
			ref, err := store.Reference(plumbing.ReferenceName(name))
			if err != nil {
				return err
			}
			if ref.Type() != plumbing.HashReference {
				return ErrProtocol
			}
			return ad.AddReference(ref)
		})
	}
	return walk("refs", 0)
}

func (op *Operation) uploadPack(ctx context.Context, store *filesystem.Storage, ad *packp.AdvRefs, limit int64) error {
	var body bytes.Buffer
	if err := bufferCGI(&body, op, limit); err != nil {
		return err
	}
	if _, err := op.cgiRequest(int64(body.Len())); err != nil {
		return err
	}
	req := packp.NewUploadPackRequest()
	if err := req.Decode(&body); err != nil {
		return err
	}
	depth, ok := req.Depth.(packp.DepthCommits)
	if !ok || depth < 0 || len(req.Wants) == 0 || len(req.Wants) > 4096 || len(req.Shallows) > 4096 {
		return ErrProtocol
	}
	advertised := map[plumbing.Hash]bool{}
	for _, h := range ad.References {
		advertised[h] = true
	}
	for _, h := range req.Wants {
		if !advertised[h] {
			return ErrDenied
		}
	}
	negotiating := body.Len() > 0
	scan := pktline.NewScanner(&body)
	done := false
	for scan.Scan() {
		data := strings.TrimSuffix(string(scan.Bytes()), "\n")
		if data == "done" {
			done = true
			break
		}
		if data == "" {
			break
		}
		if !strings.HasPrefix(data, "have ") || len(data) != 45 {
			return ErrProtocol
		}
		h := plumbing.NewHash(data[5:])
		if h.String() != data[5:] {
			return ErrProtocol
		}
		if len(req.Haves) >= 4096 {
			return ErrProtocol
		}
		req.Haves = append(req.Haves, h)
	}
	if scan.Err() != nil || body.Len() != 0 {
		return ErrProtocol
	}
	objects, update, err := uploadObjects(ctx, store, req, int(depth), done)
	if err != nil {
		return err
	}
	if err = op.cgiResponse("application/x-git-upload-pack-result"); err != nil {
		return err
	}
	if depth > 0 {
		if err = update.Encode(chunkWriter{op}); err != nil {
			return err
		}
		if !negotiating {
			return nil
		}
	}
	if err = op.WriteBody([]byte("0008NAK\n"), false); err != nil || !done {
		return err
	}
	out := bufio.NewWriterSize(chunkWriter{op}, 32<<10)
	if _, err = packfile.NewEncoder(out, store, false).Encode(objects, 0); err != nil {
		return err
	}
	return out.Flush()
}
