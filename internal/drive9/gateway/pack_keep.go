package gateway

import (
	"regexp"
	"syscall"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

var packKeepPath = regexp.MustCompile(`^objects/pack/pack-[0-9a-f]{40}\.keep$`)

// Protected by repository.mu. Never discover markers by listing the repository.
type packKeeps struct {
	active, cleaned map[string]bool
}

// Probe atomically before a non-exclusive operation. A successful
// ordinary open or replacement alone would not establish ownership.
func (k *packKeeps) needsProbe(req *pb.FsRequest) bool {
	if o := req.GetOpen(); o != nil {
		return o.Create && !o.Exclusive && !k.active[o.RelPath] && packKeepPath.MatchString(o.RelPath)
	}
	mv := req.GetRename()
	return mv != nil && !mv.NoReplace && !k.active[mv.NewRelPath] && packKeepPath.MatchString(mv.NewRelPath)
}

func (k *packKeeps) record(req *pb.FsRequest, res *pb.FsResponse) {
	ok := res.Errno == 0 && res.ErrorCode == ""
	if rm := req.GetRemove(); rm != nil {
		missing := res.Errno == int32(syscall.ENOENT) && (res.ErrorCode == "" || res.ErrorCode == "ERR_NOT_FOUND")
		if !rm.Directory && k.active[rm.RelPath] && (ok || missing) {
			delete(k.active, rm.RelPath)
			k.cleaned[rm.RelPath] = true
		}
		return
	}
	if !ok {
		return
	}
	var dst string
	switch op := req.Op.(type) {
	case *pb.FsRequest_Open:
		if op.Open.Create && op.Open.Exclusive {
			dst = op.Open.RelPath
		}
	case *pb.FsRequest_CreateExcl:
		dst = op.CreateExcl.RelPath
	case *pb.FsRequest_Link:
		dst = op.Link.NewRelPath
	case *pb.FsRequest_Rename:
		if op.Rename.OldRelPath == op.Rename.NewRelPath {
			return
		}
		delete(k.active, op.Rename.OldRelPath)
		if !op.Rename.NoReplace {
			delete(k.cleaned, op.Rename.NewRelPath)
		} else {
			dst = op.Rename.NewRelPath
		}
	}
	if packKeepPath.MatchString(dst) {
		if k.active == nil {
			k.active = make(map[string]bool)
			k.cleaned = make(map[string]bool)
		}
		delete(k.cleaned, dst)
		k.active[dst] = true
	}
}
