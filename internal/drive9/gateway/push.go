package gateway

import (
	"context"
	"io"
	"slices"

	"github.com/go-git/go-billy/v5"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

type PushSession struct {
	Body  io.Reader
	Gate  *receive.Gate
	Files billy.Filesystem
	io.Closer
}

// Push validates the decompressed prefix before permitting native receive-pack.
// The returned reader replays that prefix and streams the remaining pack.
func (op *Operation) Push(ctx context.Context, policy RepositoryPolicy) (*PushSession, error) {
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
	r, _, e := op.bind(ctx, policy, pb.RepoSlot_REPO_SLOT_PRIMARY)
	if e != nil {
		return nil, e
	}
	if !r.writable {
		r.Close()
		return nil, ErrProtocol
	}
	gate, e := receive.New(i, func(c context.Context, req receive.Intent) (map[string]bool, error) {
		return r.publish(c, req, "proc_receive")
	})
	if e != nil {
		r.Close()
		return nil, e
	}
	return &PushSession{Body: body, Gate: gate, Files: r.fs, Closer: r}, nil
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
