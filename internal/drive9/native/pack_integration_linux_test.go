//go:build drive9_fuse

package native

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"syscall"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/format/packfile"
	"github.com/go-git/go-git/v5/storage/memory"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

func packRequest(t *testing.T) (receive.Update, string) {
	s := memory.NewStorage()
	put := func(kind plumbing.ObjectType, data string) plumbing.Hash {
		o := s.NewEncodedObject()
		o.SetType(kind)
		o.SetSize(int64(len(data)))
		w, err := o.Writer()
		if err != nil {
			t.Fatal(err)
		}
		if _, err = io.WriteString(w, data); err != nil {
			t.Fatal(err)
		}
		if err = w.Close(); err != nil {
			t.Fatal(err)
		}
		h, err := s.SetEncodedObject(o)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	tree := put(plumbing.TreeObject, "")
	const who = "a <a@example.com> 1700000000 +0000\n"
	commit := put(plumbing.CommitObject, "tree "+tree.String()+"\nauthor "+who+"committer "+who+"\nfixture\n")
	u := receive.Update{Old: plumbing.ZeroHash.String(), New: commit.String(), Ref: "refs/heads/topic"}
	line := u.Old + " " + u.New + " " + u.Ref + "\x00report-status-v2\n"
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "%04x%s0000", len(line)+4, line)
	if _, err := packfile.NewEncoder(&buf, s, false).Encode([]plumbing.Hash{commit, tree}, 0); err != nil {
		t.Fatal(err)
	}
	return u, buf.String()
}

// Only the pack test needs writable storage. Keep the fixture rooted in a
// temporary directory so Git can quarantine and migrate real loose objects.
type packFiles struct {
	*kernelFiles
	root    *os.Root
	handles map[uint64]*os.File
}

func newPackFiles(t *testing.T, f *kernelFiles) *packFiles {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	p := &packFiles{f, root, make(map[uint64]*os.File)}
	t.Cleanup(func() {
		if len(p.handles) != 0 {
			t.Errorf("unclosed pack handles: %d", len(p.handles))
		}
		for _, h := range p.handles {
			h.Close()
		}
		root.Close()
	})
	for _, dir := range []string{"refs", "objects"} {
		if err = root.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err = root.WriteFile("HEAD", []byte("ref: refs/heads/main\n"), 0600); err != nil {
		t.Fatal(err)
	}
	return p
}

func packAttr(st os.FileInfo) *pb.FileAttr {
	kind := pb.NodeKind_NODE_KIND_FILE
	if st.IsDir() {
		kind = pb.NodeKind_NODE_KIND_DIR
	}
	return &pb.FileAttr{LocalNodeId: fmt.Sprint(st.Sys().(*syscall.Stat_t).Ino), Kind: kind, Mode: uint32(st.Mode().Perm()), Nlink: 1, Size: st.Size()}
}

func (p *packFiles) Call(_ context.Context, q *pb.FsRequest) (*pb.FsResponse, error) {
	r := new(pb.FsResponse)
	var err error
	var st os.FileInfo
	switch {
	case q.GetStat() != nil:
		a := q.GetStat()
		if a.HandleId != 0 {
			st, err = p.handles[a.HandleId].Stat()
		} else if a.RelPath == "" {
			st, err = p.root.Stat(".")
		} else {
			st, err = p.root.Stat(a.RelPath)
		}
	case q.GetOpen() != nil:
		a := q.GetOpen()
		flags := os.O_RDONLY
		if a.Create {
			flags = os.O_CREATE | os.O_EXCL | os.O_RDWR
		}
		var h *os.File
		h, err = p.root.OpenFile(a.RelPath, flags, 0600)
		if err == nil {
			r.HandleId = p.next.Add(1)
			p.handles[r.HandleId] = h
			st, err = h.Stat()
			if a.RelPath == "HEAD" {
				p.readHead.Store(true)
			}
		}
	case q.GetReadAt() != nil:
		a := q.GetReadAt()
		b := make([]byte, a.Length)
		var n int
		n, err = p.handles[a.HandleId].ReadAt(b, a.Offset)
		r.Data = b[:n]
		if err == io.EOF {
			r.Eof = true
			err = nil
		}
	case q.GetWriteAt() != nil:
		a := q.GetWriteAt()
		var n int
		n, err = p.handles[a.HandleId].WriteAt(a.Data, a.Offset)
		r.BytesWritten = int64(n)
	case q.GetClose() != nil:
		id := q.GetClose().HandleId
		err = p.handles[id].Close()
		delete(p.handles, id)
	case q.GetFlush() != nil, q.GetFsync() != nil:
	case q.GetMkdir() != nil:
		name := q.GetMkdir().RelPath
		if err = p.root.Mkdir(name, 0700); err == nil {
			st, err = p.root.Stat(name)
		}
	case q.GetLink() != nil:
		a := q.GetLink()
		if err = p.root.Link(a.OldRelPath, a.NewRelPath); err == nil {
			st, err = p.root.Stat(a.NewRelPath)
		}
	case q.GetRename() != nil:
		a := q.GetRename()
		err = p.root.Rename(a.OldRelPath, a.NewRelPath)
	case q.GetRemove() != nil:
		err = p.root.Remove(q.GetRemove().RelPath)
	case q.GetReadDir() != nil:
		var entries []os.DirEntry
		entries, err = fs.ReadDir(p.root.FS(), q.GetReadDir().RelPath)
		for _, entry := range entries {
			info, e := entry.Info()
			if e != nil {
				return nil, e
			}
			a := packAttr(info)
			r.Entries = append(r.Entries, &pb.DirEntry{Name: entry.Name(), Attr: a, Kind: a.Kind})
		}
	default:
		return nil, fmt.Errorf("unexpected %T", q.Op)
	}
	if st != nil {
		r.Attr = packAttr(st)
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		r.Errno = int32(errno)
		err = nil
	}
	return r, err
}
