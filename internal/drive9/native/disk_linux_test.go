package native

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"testing"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
	"github.com/ngaut/agent-git-service/internal/drive9/repofs"
	"golang.org/x/sys/unix"
)

type diskFiles struct {
	headSize int64
	listed   bool
	renamed  []string
	failSync bool
}

func (f *diskFiles) Call(_ context.Context, r *pb.FsRequest) (*pb.FsResponse, error) {
	res := &pb.FsResponse{}
	switch {
	case r.GetStat() != nil && r.GetStat().RelPath == "HEAD" && !r.GetStat().FollowSymlinks:
		res.Attr = &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_FILE, Size: f.headSize}
	case r.GetReadDir() != nil:
		f.listed = true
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
		{"exact", 10, false, nil}, {"snapshot overflow", 3, false, ErrSnapshotTooLarge}, {"pack overflow", 6, false, syscall.EFBIG},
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
	if (diskLimits{}).apply() != unix.EINVAL {
		t.Fatal("missing limits")
	}
	if err := (diskLimits{limit, 192 << 20, 64}).apply(); err != nil {
		t.Fatal(err)
	}
	for resource, want := range map[int]uint64{unix.RLIMIT_FSIZE: limit, unix.RLIMIT_DATA: 192 << 20, unix.RLIMIT_NPROC: 64} {
		var got unix.Rlimit
		if err := unix.Getrlimit(resource, &got); err != nil || got.Cur != want || got.Max != want {
			t.Fatal(resource, got, err)
		}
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

func TestDiskDiscovery(t *testing.T) {
	for _, tc := range []struct {
		req      CGI
		headOnly bool
	}{
		{CGI{Discovery: true, Protocol: "version=2"}, true},
		{CGI{Discovery: true, Protocol: "x:version=2:y"}, true},
		{CGI{Discovery: true, Protocol: "version=20"}, false},
		{CGI{Discovery: true, Protocol: "version=1"}, false},
		{CGI{Discovery: true, Receive: true, Protocol: "version=2"}, false},
		{CGI{Length: 4, Protocol: "version=2"}, false},
	} {
		files := &diskFiles{headSize: 4}
		remote, err := repofs.New(t.Context(), files, 4096, false)
		if err != nil {
			t.Fatal(err)
		}
		root, err := os.OpenRoot(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		d := diskRepo{remote: remote, root: root, remaining: 4}
		if err := d.snapshot(tc.req); err != nil || files.listed == tc.headOnly || d.remaining != 0 {
			t.Fatal(tc, files.listed, err)
		}
		if head, err := root.ReadFile("HEAD"); err != nil || string(head) != "head" {
			t.Fatal(err)
		}
		if tc.headOnly {
			if info, err := root.Stat("refs"); err != nil || !info.IsDir() {
				t.Fatal(err)
			}
		}
		root.Close()
	}
}

type frameReader struct {
	r     io.Reader
	reads int
}

func (f *frameReader) Read(p []byte) (int, error) { f.reads++; return f.r.Read(p) }
func TestDiskCopyFrames(t *testing.T) {
	const size = 2*(256<<10) + 1
	for _, n := range []int{size, size - 1, size + 1, 0} {
		src := &frameReader{r: bytes.NewReader(make([]byte, n))}
		dst, err := os.CreateTemp(t.TempDir(), "copy")
		if err != nil {
			t.Fatal(err)
		}
		err = copyFile(dst, io.NopCloser(src), size)
		if n == size && (err != nil || src.reads != 4) {
			t.Fatal(err, src.reads)
		}
		if n != size && !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatal(err)
		}
	}
}

func TestDiskOversizeBeforeIO(t *testing.T) {
	ep, ticket, err := filepipe.New(&diskFiles{headSize: diskLimit + 1})
	if err != nil {
		t.Fatal(err)
	}
	job := httpJob{files: ep, request: CGI{Discovery: true}}
	job.launch.Ticket, job.launch.Frame = ticket, 4096
	ready := make(chan struct{})
	if err := job.runDisk(t.Context(), t.TempDir(), LaunchLimits{SnapshotReady: ready}, nil, nil); err != ErrSnapshotTooLarge {
		t.Fatal(err)
	}
	select {
	case <-ready:
		t.Fatal("oversized snapshot started CGI input")
	default:
	}
}
