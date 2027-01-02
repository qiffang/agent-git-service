package native

import (
	"context"
	"errors"
	"os"
	"strings"
	"syscall"
	"testing"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/repofs"
)

type diskFiles struct {
	headSize int64
	renamed  []string
	failSync bool
}

func (f *diskFiles) Call(_ context.Context, r *pb.FsRequest) (*pb.FsResponse, error) {
	res := &pb.FsResponse{}
	switch {
	case r.GetReadDir() != nil:
		a := &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_FILE, Size: f.headSize}
		res.Entries = []*pb.DirEntry{{Name: "config", Attr: a}, {Name: "HEAD", Attr: a}}
	case r.GetOpen() != nil:
		res.HandleId = 1
	case r.GetReadAt() != nil:
		res.Data = []byte("head")
		res.Eof = true
	case r.GetWriteAt() != nil:
		res.BytesWritten = int64(len(r.GetWriteAt().Data))
	case r.GetFsync() != nil && f.failSync:
		return nil, syscall.EIO
	case r.GetRename() != nil:
		if !r.GetRename().NoReplace {
			return nil, syscall.EINVAL
		}
		f.renamed = append(f.renamed, r.GetRename().NewRelPath)
	case r.GetFlush() != nil, r.GetFsync() != nil, r.GetClose() != nil, r.GetRemove() != nil, r.GetMkdir() != nil:
	default:
		return nil, syscall.EINVAL
	}
	return res, nil
}
func TestDiskSnapshotAndWriteback(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget int64
		fail   bool
		want   error
	}{
		{"exact", 10, false, nil}, {"snapshot overflow", 3, false, syscall.EFBIG}, {"pack overflow", 6, false, syscall.EFBIG},
		{"index overflow", 9, false, syscall.EFBIG}, {"sync failed", 10, true, syscall.EIO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := &diskFiles{headSize: 4, failSync: tc.fail}
			remote, err := repofs.New(t.Context(), files, 4096, true)
			if err != nil {
				t.Fatal(err)
			}
			root, err := os.OpenRoot(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			d := diskRepo{root: root, remote: remote, remaining: tc.budget, existing: map[string]bool{}}
			if err = d.stage(""); err != nil {
				if tc.budget != 3 || !errors.Is(err, tc.want) {
					t.Fatal(err)
				}
				return
			}
			if _, err = root.Stat("config"); !os.IsNotExist(err) {
				t.Fatal("untrusted config copied")
			}
			if err = root.MkdirAll("objects/pack", 0700); err != nil {
				t.Fatal(err)
			}
			base := "objects/pack/pack-" + strings.Repeat("a", 40)
			for _, ext := range []string{".idx", ".pack", ".keep"} {
				if err = root.WriteFile(base+ext, []byte("abc"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			err = d.install(t.Context())
			if !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
			if err != nil && len(files.renamed) != 0 {
				t.Fatal(files.renamed)
			}
			if err == nil && (d.remaining != 0 || strings.Join(files.renamed, " ") != base+".pack "+base+".idx") {
				t.Fatal(files.renamed)
			}
		})
	}
}
