package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/cache"
	"github.com/go-git/go-git/v5/plumbing/format/packfile"
	"github.com/go-git/go-git/v5/plumbing/format/pktline"
	"github.com/go-git/go-git/v5/storage/filesystem"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

// Check the complete pack before writing to the bound repository. Count
// both the inflated delta instructions and their reconstructed objects.
func checkPack(ctx context.Context, pack []byte, budget int64) error {
	s := packfile.NewScanner(bytes.NewReader(pack))
	_, n, e := s.Header()
	if e != nil || n > 65536 {
		return ErrProtocol
	}
	for range n {
		if err := ctx.Err(); err != nil {
			return err
		}
		h, e := s.NextObjectHeader()
		if e != nil || h.Length < 0 || h.Length > budget {
			return ErrProtocol
		}
		budget -= h.Length
		var delta bytes.Buffer
		var w io.Writer = io.Discard
		if h.Type.IsDelta() {
			w = &delta
		}
		size, _, err := s.NextObject(w)
		if err != nil || size != h.Length {
			return ErrProtocol
		}
		if h.Type.IsDelta() {
			base, e := binary.ReadUvarint(&delta)
			if e != nil || base > 64<<20 {
				return ErrProtocol
			}
			target, e := binary.ReadUvarint(&delta)
			if e != nil || target > uint64(budget) {
				return ErrProtocol
			}
			budget -= int64(target)
		}
	}
	if _, e = s.Checksum(); e != nil {
		return e
	}
	end, e := s.SeekFromStart(0)
	if e != nil || end != int64(len(pack)) {
		return ErrProtocol
	}
	return nil
}

func (op *Operation) goPush(ctx context.Context, policy RepositoryPolicy, limit int64) error {
	if _, e := op.cgiRequest(op.start.HttpRequest.ContentLength); e != nil {
		return e
	}
	i, _, err := receive.Freeze(op)
	if err != nil || !matches(i, op.start.PushIntent) || i.SideBand64K || i.ReportV2 || len(i.ShallowOIDs) > 0 {
		return ErrProtocol
	}
	r, _, err := op.bindResolved(ctx, policy, pb.RepoSlot_REPO_SLOT_PRIMARY)
	if err != nil {
		return err
	}
	defer r.Close()
	if !r.writable {
		return ErrProtocol
	}
	if err = op.receivePack(ctx, r, i, limit); err != nil {
		return err
	}
	// Publish once, after EOF, through the same policy and receipt checks as proc-receive.
	result, e := r.publish(ctx, i, "proc_receive")
	if e != nil {
		return e
	}
	var report bytes.Buffer
	enc := pktline.NewEncoder(&report)
	if e = enc.EncodeString("unpack ok\n"); e != nil {
		return e
	}
	for _, u := range i.Updates {
		line := "ng " + u.Ref + " denied\n"
		if result[u.Ref] {
			line = "ok " + u.Ref + "\n"
		}
		if e = enc.EncodeString(line); e != nil {
			return e
		}
	}
	if e = enc.Flush(); e != nil {
		return e
	}
	if e = op.cgiResponse("application/x-git-receive-pack-result"); e != nil {
		return e
	}
	return op.WriteBody(report.Bytes(), false)
}

func (op *Operation) receivePack(ctx context.Context, r *repository, i receive.Intent, limit int64) error {
	for _, u := range i.Updates {
		if u.New != plumbing.ZeroHash.String() {
			store := filesystem.NewStorage(r.fs, cache.NewObjectLRUDefault())
			var body bytes.Buffer
			if err := bufferCGI(&body, op, limit); err != nil {
				return err
			}
			if err := checkPack(ctx, body.Bytes(), limit); err != nil {
				return err
			}
			p, e := packfile.NewParserWithStorage(packfile.NewScanner(bytes.NewReader(body.Bytes())), store)
			if e != nil {
				return e
			}
			if _, e = p.Parse(); e != nil {
				return e
			}
			break
		}
	}
	if _, e := io.ReadFull(op, make([]byte, 1)); e != io.EOF {
		return ErrProtocol
	}
	return nil
}
