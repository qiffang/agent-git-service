package metadb

import (
	"context"
	"slices"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"google.golang.org/protobuf/proto"
)

// AuthorizeRefs is the Smart HTTP policy boundary. Re-resolve the immutable
// target on both sides of the policy lookup without holding locks across it.
func (a *Authority) AuthorizeRefs(ctx context.Context, start *pb.SessionStart, epoch uint64, repoID, source string, updates []receive.Update) (map[receive.Update]gateway.RefDecision, error) {
	if a == nil || source != "proc_receive" || !frozenSubset(start.GetPushIntent(), updates) {
		return nil, gateway.ErrDenied
	}
	policy, ok := a.policy.(gateway.RefPolicy)
	if !ok {
		return nil, errState
	}
	verify := func() error {
		b, err := a.ResolveRepository(ctx, start, epoch, pb.RepoSlot_REPO_SLOT_PRIMARY)
		if err != nil {
			return err
		}
		if b.RepoId != repoID || b.Mode != pb.AccessMode_ACCESS_MODE_READ_WRITE {
			return gateway.ErrDenied
		}
		return ctx.Err()
	}
	if err := verify(); err != nil {
		return nil, err
	}
	result, err := policy.AuthorizeRefs(ctx, proto.Clone(start).(*pb.SessionStart), epoch, repoID, source, slices.Clone(updates))
	if err != nil {
		return nil, err
	}
	if err = verify(); err != nil {
		return nil, err
	}
	return result, nil
}

func frozenSubset(f *pb.FrozenPushIntent, updates []receive.Update) bool {
	if f == nil || len(updates) == 0 || len(f.Refs) > 4096 || len(updates) > len(f.Refs) || f.Atomic && len(updates) != len(f.Refs) {
		return false
	}
	expected := make(map[string]receive.Update, len(f.Refs))
	for _, r := range f.Refs {
		if r == nil || r.RefName == "" {
			return false
		}
		if _, ok := expected[r.RefName]; ok {
			return false
		}
		expected[r.RefName] = receive.Update{Ref: r.RefName, Old: r.OldOid, New: r.NewOid}
	}
	for _, u := range updates {
		if v, ok := expected[u.Ref]; !ok || v != u {
			return false
		}
		delete(expected, u.Ref)
	}
	return true
}
