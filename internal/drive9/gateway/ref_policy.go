package gateway

import (
	"context"
	"slices"
	"strings"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

// A decision applies to one exact update, never to a ref name alone.
type RefDecision uint8

const (
	RejectRef RefDecision = iota
	RequireFastForward
	PermitForceOrDelete
)

// RefPolicy runs in the trusted parent on the already bound repository.
// Decisions must include every requested tuple, including explicit denials.
type RefPolicy interface {
	AuthorizeRefs(context.Context, *pb.SessionStart, uint64, string, string, []receive.Update) (map[receive.Update]RefDecision, error)
}

func (r *repository) planRefs(ctx context.Context, i receive.Intent, source string) (*pb.FsPublishRefsOp, error) {
	if r.refs == nil || len(i.Updates) == 0 || len(i.Updates) > 4096 {
		return nil, ErrProtocol
	}
	if err := r.Check(ctx, true); err != nil {
		return nil, err
	}
	check, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	stop := context.AfterFunc(r.ctx, cancel)
	defer stop()
	decisions, err := r.refs(check, source, slices.Clone(i.Updates))
	if err != nil {
		return nil, err
	}
	if err = check.Err(); err != nil {
		return nil, err
	}
	return selectRefs(i, source, decisions)
}

func selectRefs(i receive.Intent, source string, decisions map[receive.Update]RefDecision) (*pb.FsPublishRefsOp, error) {
	if len(decisions) != len(i.Updates) || len(decisions) == 0 {
		return nil, ErrProtocol
	}
	op := &pb.FsPublishRefsOp{Source: source, Atomic: i.Atomic, HasPushOptions: i.PushOptions}
	for _, o := range i.Options {
		op.PushOptions = append(op.PushOptions, []byte(o))
	}
	seen := make(map[string]bool, len(i.Updates))
	const zero = "0000000000000000000000000000000000000000"
	for _, u := range i.Updates {
		d, ok := decisions[u]
		if !ok || seen[u.Ref] || d > PermitForceOrDelete {
			return nil, ErrProtocol
		}
		seen[u.Ref] = true
		if d == RejectRef {
			continue
		}
		force := d == PermitForceOrDelete
		if force && u.Old == zero {
			return nil, ErrProtocol
		}
		if !force && (u.New == zero || strings.HasPrefix(u.Ref, "refs/tags/") && u.Old != zero) {
			continue
		}
		op.Updates = append(op.Updates, &pb.RefMutation{RefName: u.Ref, OldOid: u.Old, NewOid: u.New, AllowNonFf: force})
	}
	if i.Atomic && len(op.Updates) != len(i.Updates) {
		op.Updates = nil
	}
	return op, nil
}
