package gateway

import (
	"context"
	"errors"
	"maps"
	"math"
	"os"
	"slices"
	"syscall"

	"sync"
	"sync/atomic"

	"github.com/go-git/go-billy/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/ngaut/agent-git-service/internal/drive9/adapter"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"github.com/ngaut/agent-git-service/internal/drive9/repofs"
	"github.com/ngaut/agent-git-service/internal/gitstore"
	"google.golang.org/protobuf/proto"
)

type repository struct {
	refs     func(context.Context, string, receive.Intent) (map[receive.Update]RefDecision, error)
	ctx      context.Context
	cancel   context.CancelFunc
	m        *mux
	slot     pb.RepoSlot
	writable bool
	fs       *repofs.FS
	closed   atomic.Bool
	attached atomic.Bool
	mu       sync.Mutex
	sealed   bool
	keeps    packKeeps
	dirty    map[uint64]bool
	failed   error
}

var _ gitstore.RepositoryStream = (*repository)(nil)

// Both peers lock canonical decimal IDs in strict ASCII byte order.
func nextRepoID(last, id string) bool {
	if len(id) == 0 || id[0] == '0' {
		return false
	}
	for i := range len(id) {
		if id[i] < '0' || id[i] > '9' {
			return false
		}
	}
	return id > last
}

func (m *mux) bind(ctx context.Context, req *pb.BindRepoRequest, discovery bool) (*repository, error) {
	if req == nil || req.RepoId == "" || req.Space == "" || req.RepoName == "" || req.ReqSeq != 0 {
		return nil, ErrProtocol
	}
	writable := req.Mode == pb.AccessMode_ACCESS_MODE_READ_WRITE
	if !writable && (req.Mode != pb.AccessMode_ACCESS_MODE_READ_ONLY || req.CreateIfMissing) {
		return nil, ErrProtocol
	}
	switch req.Slot {
	case pb.RepoSlot_REPO_SLOT_PRIMARY:
	case pb.RepoSlot_REPO_SLOT_SECONDARY_SRC:
		if writable {
			return nil, ErrProtocol
		}
	default:
		return nil, ErrProtocol
	}
	m.bindMu.Lock()
	defer m.bindMu.Unlock()
	if m.ending || m.bound[req.Slot] != nil || !nextRepoID(m.lastID, req.RepoId) {
		return nil, ErrProtocol
	}
	m.lastID = req.RepoId
	b := proto.Clone(req).(*pb.BindRepoRequest)
	frame, e := m.exchange(ctx, func(seq uint64) *pb.AGSFrame {
		b.ReqSeq = seq
		return &pb.AGSFrame{Payload: &pb.AGSFrame_BindRepo{BindRepo: b}}
	})
	if e != nil {
		return nil, e
	}
	res := frame.GetBindRepoResponse()
	if res.ErrorCode != "" || res.Errno != 0 {
		return nil, failedBind(res.ErrorCode)
	}
	if res.RootAttr.GetKind() != pb.NodeKind_NODE_KIND_DIR || res.RootAttr.GetLocalNodeId() == "" || writable && res.WriteGeneration <= 0 || !writable && res.ReadSnapshotGen <= 0 {
		return nil, ErrProtocol
	}
	// On initial push discovery only the bind itself may create a repo.
	// Both the Go filesystem and the native adapter get a read-only view.
	writable = writable && !discovery
	r := &repository{m: m, slot: b.Slot, writable: writable, dirty: map[uint64]bool{}}
	r.ctx, r.cancel = context.WithCancel(m.ctx)
	r.fs, e = repofs.New(r.ctx, r, m.frame, writable)
	if e != nil {
		return nil, e
	}
	m.bound[req.Slot] = r
	return r, nil
}

func (r *repository) Filesystem() billy.Filesystem { return r.fs }

func (r *repository) Check(ctx context.Context, write bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.closed.Load() || write && !r.writable {
		return os.ErrPermission
	}
	return r.m.guard()
}

func (r *repository) Close() error {
	if r.closed.CompareAndSwap(false, true) {
		r.cancel()
	}
	return nil
}

func (r *repository) Call(ctx context.Context, in *pb.FsRequest) (*pb.FsResponse, error) {
	if _, ok := in.GetOp().(*pb.FsRequest_PublishRefs); ok {
		return nil, ErrProtocol
	}
	return r.call(ctx, in)
}

func (r *repository) call(ctx context.Context, in *pb.FsRequest) (*pb.FsResponse, error) {
	if in == nil || in.Op == nil || !validPayload(in) || in.ReqSeq != 0 || in.MutSeq != 0 || in.Slot != 0 {
		return nil, ErrProtocol
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if read := in.GetReadAt(); read != nil && int64(read.Length) > int64(r.m.frame) {
		return nil, ErrProtocol
	}
	if write := in.GetWriteAt(); write != nil && len(write.Data) > r.m.frame {
		r.failed = ErrProtocol
		return nil, ErrProtocol
	}
	mut := true
	switch in.Op.(type) {
	case *pb.FsRequest_Stat, *pb.FsRequest_ReadDir, *pb.FsRequest_ReadLink, *pb.FsRequest_ReadAt, *pb.FsRequest_Result, *pb.FsRequest_Flush, *pb.FsRequest_Fsync:
		mut = false
	case *pb.FsRequest_Open:
		op := in.GetOpen()
		if op == nil {
			return nil, ErrProtocol
		}
		mut = op.Flags != pb.OpenFlags_OPEN_RDONLY || op.Create || op.Trunc
	case *pb.FsRequest_Close:
		mut = r.dirty[in.GetClose().GetHandleId()]
	case *pb.FsRequest_PublishRefs:
		if len(r.dirty) > 0 || r.failed != nil {
			return nil, ErrProtocol
		}
	}
	if mut && r.sealed {
		// Git still unlinks its lock after proc-receive. Only this exact
		// marker was already removed under the same lock before sealing.
		if rm := in.GetRemove(); rm != nil && !rm.Directory && r.keeps.cleaned[rm.RelPath] {
			if err := r.Check(ctx, true); err != nil {
				return nil, err
			}
			return &pb.FsResponse{Errno: int32(syscall.ENOENT)}, nil
		}
		return nil, ErrProtocol
	}
	if e := r.Check(ctx, mut); e != nil {
		return nil, e
	}
	if in.GetPublishRefs() != nil {
		for _, name := range slices.Sorted(maps.Keys(r.keeps.active)) {
			rm := &pb.FsRequest{Op: &pb.FsRequest_Remove{Remove: &pb.FsRemoveOp{RelPath: name}}}
			if _, err := r.exchangeLocked(ctx, rm, true); err != nil {
				return nil, err
			}
			if r.keeps.active[name] {
				r.failed = ErrProtocol
				return nil, ErrProtocol
			}
			if err := r.Check(ctx, true); err != nil {
				return nil, err
			}
		}
		r.sealed = true
	}
	if mut && r.attached.Load() && r.keeps.needsProbe(in) {
		probe := proto.Clone(in).(*pb.FsRequest)
		if o := probe.GetOpen(); o != nil {
			o.Exclusive = true
		} else {
			probe.GetRename().NoReplace = true
		}
		res, err := r.exchangeLocked(ctx, probe, true)
		if err != nil || res.Errno != int32(syscall.EEXIST) {
			return res, err
		}
		if err := r.Check(ctx, true); err != nil {
			return nil, err
		}
		if in.GetOpen() != nil {
			in = proto.Clone(in).(*pb.FsRequest)
			in.GetOpen().Create = false
			mut = in.GetOpen().Flags != pb.OpenFlags_OPEN_RDONLY || in.GetOpen().Trunc
		}
	}
	return r.exchangeLocked(ctx, in, mut)
}

func (r *repository) exchangeLocked(ctx context.Context, in *pb.FsRequest, mut bool) (*pb.FsResponse, error) {
	callctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(r.ctx, cancel)
	defer stop()
	req := proto.Clone(in).(*pb.FsRequest)
	track := mut && r.attached.Load()
	frame, e := r.m.exchange(callctx, func(seq uint64) *pb.AGSFrame {
		req.ReqSeq = seq
		req.Slot = r.slot
		if mut {
			r.m.mut++
			req.MutSeq = r.m.mut
		}
		return &pb.AGSFrame{Payload: &pb.AGSFrame_FsRequest{FsRequest: req}}
	})
	if e != nil {
		r.failed = e
		return nil, e
	}
	res := frame.GetFsResponse()
	if track {
		r.keeps.record(req, res)
	}
	if res.Errno != 0 || res.ErrorCode != "" {
		switch req.Op.(type) {
		case *pb.FsRequest_WriteAt, *pb.FsRequest_Flush, *pb.FsRequest_Fsync, *pb.FsRequest_Close, *pb.FsRequest_Truncate:
			r.failed = ErrProtocol
		}
		return res, nil
	}
	if req.GetOpen() != nil && mut {
		if res.HandleId == 0 || r.dirty[res.HandleId] {
			r.failed = ErrProtocol
			return nil, ErrProtocol
		}
		r.dirty[res.HandleId] = true
	}
	if req.GetClose() != nil {
		delete(r.dirty, req.GetClose().HandleId)
	}
	if op := req.GetWriteAt(); op != nil && (res.BytesWritten != int64(len(op.Data)) || op.Append && (res.PinnedOffset < 0 || res.PinnedOffset > math.MaxInt64-res.BytesWritten)) {
		r.failed = ErrProtocol
	}
	return res, nil
}

func (r *repository) PublishRef(ctx context.Context, ref string, old, next plumbing.Hash) error {
	statuses, e := r.publish(ctx, receive.Intent{Atomic: true, Updates: []receive.Update{{Old: old.String(), New: next.String(), Ref: ref}}}, "go_commit")
	if e != nil {
		return e
	}
	if !statuses[ref] {
		return gitstore.ErrRefChanged
	}
	return nil
}

func (r *repository) publish(ctx context.Context, i receive.Intent, source string) (map[string]bool, error) {
	op, e := r.planRefs(ctx, i, source)
	if e != nil {
		return nil, e
	}
	// An empty publication requests cleanup of already installed objects.
	res, e := r.call(ctx, &pb.FsRequest{Op: &pb.FsRequest_PublishRefs{PublishRefs: op}})
	if e != nil || res == nil || res.Errno != 0 || res.ErrorCode != "" || (res.Outcome != pb.OperationOutcome_OPERATION_OUTCOME_UNSPECIFIED && res.Outcome != pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED) || len(res.RefStatuses) != len(op.Updates) {
		r.m.cancel(receive.ErrUnknown)
		return nil, errors.Join(receive.ErrUnknown, e)
	}
	if len(op.Updates) == 0 {
		denied := make(map[string]bool, len(i.Updates))
		for _, u := range i.Updates {
			denied[u.Ref] = false
		}
		return denied, nil
	}
	sent := receive.Intent{Atomic: i.Atomic}
	for _, u := range op.Updates {
		sent.Updates = append(sent.Updates, receive.Update{Ref: u.RefName, Old: u.OldOid, New: u.NewOid})
	}
	statuses, err := validateRefs(sent, res.RefStatuses)
	if err != nil {
		r.m.cancel(err)
		return nil, err
	}
	for _, u := range i.Updates {
		if _, ok := statuses[u.Ref]; !ok {
			statuses[u.Ref] = false
		}
	}
	return statuses, nil
}

func validateRefs(i receive.Intent, refs []*pb.RefPublishStatus) (map[string]bool, error) {
	if len(refs) == 0 || len(refs) != len(i.Updates) {
		return nil, receive.ErrUnknown
	}
	statuses := map[string]bool{}
	for j, s := range refs {
		u := i.Updates[j]
		_, duplicate := statuses[u.Ref]
		if duplicate || s == nil || s.RefName != u.Ref || s.Ok && s.CommittedOid != u.New || i.Atomic && s.Ok != refs[0].Ok {
			return nil, receive.ErrUnknown
		}
		statuses[u.Ref] = s.Ok
	}
	return statuses, nil
}

// A returning handler must already have joined all its workers.
func (m *mux) drained() bool {
	if !m.bindMu.TryLock() {
		return false
	}
	defer m.bindMu.Unlock()
	m.ending = true
	for _, r := range m.bound {
		if r == nil {
			continue
		}
		if !r.closed.Load() || !r.mu.TryLock() {
			return false
		}
		ok := r.failed == nil && len(r.dirty) == 0
		r.mu.Unlock()
		if !ok {
			return false
		}
	}
	return true
}

func validPayload(req *pb.FsRequest) bool {
	msg := req.ProtoReflect()
	field := msg.WhichOneof(msg.Descriptor().Oneofs().ByName("op"))
	return field != nil && msg.Get(field).Message().IsValid()
}

// NativeFiles grants a single private adapter access to the already bound
// primary repository. Secondary sources are never mounted in the Git child.
func (op *Operation) NativeFiles(ctx context.Context, uid, gid, idBytes uint32) (*filepipe.Endpoint, adapter.Launch, error) {
	if op == nil || op.mux == nil {
		return nil, adapter.Launch{}, ErrProtocol
	}
	m := op.mux
	m.bindMu.Lock()
	defer m.bindMu.Unlock()
	r := m.bound[pb.RepoSlot_REPO_SLOT_PRIMARY]
	if m.ending || r == nil || !r.attached.CompareAndSwap(false, true) {
		return nil, adapter.Launch{}, ErrProtocol
	}
	if err := r.Check(ctx, false); err != nil {
		return nil, adapter.Launch{}, err
	}
	ep, ticket, err := filepipe.New(r)
	if err != nil {
		return nil, adapter.Launch{}, err
	}
	l := adapter.Launch{Ticket: ticket, UID: uid, GID: gid, IDBytes: idBytes, Frame: uint32(m.frame)}
	if r.writable {
		l.Writable = 1
	}
	if _, err := l.Options(); err != nil {
		return nil, adapter.Launch{}, err
	}
	return ep, l, nil
}
