package native

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"testing"
	"time"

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

func TestDiskPushLimit(t *testing.T) {
	if os.Getenv("AGS_TEST_SMALL_RLIMIT") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestDiskPushLimit$")
		cmd.Env = append(os.Environ(), "AGS_TEST_SMALL_RLIMIT=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatal(err, string(out))
		}
		return
	}
	signal.Ignore(syscall.SIGXFSZ)
	d := diskRepo{remaining: 8193}
	limit := d.fileLimit(true)
	if limit != 4096 || d.fileLimit(false) != diskLimit {
		t.Fatal(limit)
	}
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: limit, Max: limit}); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, ext := range []string{".pack", ".idx"} {
		f, err := os.Create(dir + "/new" + ext)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.Write(make([]byte, limit)); err != nil {
			t.Fatal(err)
		}
		if _, err = f.Write([]byte{1}); !errors.Is(err, syscall.EFBIG) {
			t.Fatal(err)
		}
		if err = f.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDiskCleanupBeforeReadmission(t *testing.T) {
	if os.Geteuid() == 0 || os.Getegid() == 0 {
		t.Skip("non-root scratch mode")
	}
	parent, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	slot := Resources{1, 1, 1, 1}
	p, err := NewDiskPool(slot, slot)
	if err != nil {
		t.Fatal(err)
	}
	p.queueLimit = 20 * time.Millisecond
	block := make(chan struct{})
	base := &group{block: block, pipes: make(chan struct{})}
	g, err := p.Supervise(parent, base)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- p.Run(t.Context(), "a", g, success) }()
	<-base.pipes
	_, before := os.Stat(g.workDir)
	busy := p.acquire(t.Context(), "b")
	close(block)
	if err = <-done; err != nil || before != nil || busy != ErrUnavailable {
		t.Fatal(err, before, busy)
	}
	if _, err = os.Stat(g.workDir); !os.IsNotExist(err) {
		t.Fatal("scratch not removed")
	}
	if err = p.Run(t.Context(), "b", &group{}, success); err != nil {
		t.Fatal(err)
	}
}
