package gateway

import (
	"bytes"
	"errors"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/go-git/go-billy/v5"
	"github.com/go-git/go-billy/v5/memfs"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/format/idxfile"
	"github.com/go-git/go-git/v5/plumbing/format/objfile"
	"github.com/go-git/go-git/v5/plumbing/format/packfile"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp"
	"github.com/go-git/go-git/v5/storage/memory"
)

type testPackFS struct {
	billy.Filesystem
	visited int
	repeat  int
}

func (f *testPackFS) VisitDir(name string, visit func(os.FileInfo) error) error {
	files, err := f.Filesystem.ReadDir(name)
	if err != nil {
		return err
	}
	for range f.repeat {
		for _, file := range files {
			f.visited++
			if err := visit(file); err != nil {
				return err
			}
		}
	}
	return nil
}

func TestUploadLargeLooseHeader(t *testing.T) {
	fs := &testPackFS{Filesystem: memfs.New(), repeat: 1}
	var compressed bytes.Buffer
	w := objfile.NewWriter(&compressed)
	const size = 64<<20 + 1
	if err := w.WriteHeader(plumbing.BlobObject, size); err != nil {
		t.Fatal(err)
	}
	chunk := make([]byte, 64<<10)
	for left := size; left > 0; left -= len(chunk) {
		if _, err := w.Write(chunk[:min(len(chunk), left)]); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	h := w.Hash()
	f, err := fs.Create("objects/" + h.String()[:2] + "/" + h.String()[2:])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(f, &compressed); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	store := goStorage(t.Context(), fs)
	item, err := store.EncodedObject(plumbing.AnyObject, h)
	if err != nil {
		t.Fatal(err)
	}
	if _, eager := item.(*plumbing.MemoryObject); eager || item.Size() != size {
		t.Fatal("expected lazy header", item.Size())
	}
	req := packp.NewUploadPackRequest()
	req.Wants = []plumbing.Hash{h}
	if _, _, err := uploadObjects(t.Context(), store, req, 0, true); !errors.Is(err, ErrProtocol) {
		t.Fatal("over budget", err)
	}
}

func TestUploadPackIndexLimits(t *testing.T) {
	fs := &testPackFS{Filesystem: memfs.New(), repeat: 1}
	src := memory.NewStorage()
	var ids []plumbing.Hash
	for _, value := range []string{"first", "second"} {
		o := src.NewEncodedObject()
		o.SetType(plumbing.BlobObject)
		w, err := o.Writer()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(w, strings.Repeat(value, 1024)); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		id, err := src.SetEncodedObject(o)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
		var buf bytes.Buffer
		if _, err := packfile.NewEncoder(&buf, src, false).Encode([]plumbing.Hash{id}, 0); err != nil {
			t.Fatal(err)
		}
		if err := packfile.UpdateObjectStorage(goStorage(t.Context(), fs), &buf); err != nil {
			t.Fatal(err)
		}
	}
	files, err := fs.ReadDir("objects/pack")
	if err != nil || len(files) != 4 {
		t.Fatal(len(files), err)
	}
	var total int64
	var index string
	for _, file := range files {
		if strings.HasSuffix(file.Name(), ".idx") {
			total += file.Size()
			index = "objects/pack/" + file.Name()
		}
	}
	read := func(limit int64) error {
		store := goStorage(t.Context(), fs)
		store.Filesystem().(*packFS).indexBytesLeft = limit
		_, err := packfile.NewEncoder(io.Discard, store, false).Encode(ids, 0)
		return err
	}
	if err := read(total); err != nil {
		t.Fatal("exact", err)
	}
	if err := read(total - 1); !errors.Is(err, ErrProtocol) {
		t.Fatal("cumulative", err)
	}
	fs.visited = 0
	fs.repeat = maxPackEntries
	if err := read(maxIndexBytes); !errors.Is(err, ErrProtocol) || fs.visited != maxPackEntries+1 {
		t.Fatal("iteration", fs.visited, err)
	}
	fs.repeat = 1
	f, err := fs.OpenFile(index, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Seek(8+255*4, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{0, 0, 0, 2}); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := read(maxIndexBytes); !errors.Is(err, idxfile.ErrMalformedIdxFile) || !strings.Contains(err.Error(), "file size") {
		t.Fatal("fanout", err)
	}
}

func TestStoredDeltaBudget(t *testing.T) {
	src, ids := similarBlobs(t)
	for _, ref := range []bool{false, true} {
		var buf bytes.Buffer
		if _, err := packfile.NewEncoder(&buf, src, ref).Encode(ids, 10); err != nil {
			t.Fatal(err)
		}
		s := packfile.NewScanner(bytes.NewReader(buf.Bytes()))
		base, err := s.NextObjectHeader()
		if err != nil || base.Type != plumbing.BlobObject {
			t.Fatal("base", err)
		}
		if _, _, err := s.NextObject(io.Discard); err != nil {
			t.Fatal(err)
		}
		delta, err := s.NextObjectHeader()
		if err != nil || !delta.Type.IsDelta() {
			t.Fatal("expected delta", err)
		}
		fs := &testPackFS{Filesystem: memfs.New(), repeat: 1}
		size := int64(buf.Len())
		if err := packfile.UpdateObjectStorage(goStorage(t.Context(), fs), &buf); err != nil {
			t.Fatal(err)
		}
		read := func(compressed, expanded int64) error {
			store := goStorage(t.Context(), fs)
			f := store.Filesystem().(*packFS)
			f.packBytesLeft = compressed
			f.inflatedLeft = expanded
			_, err := packfile.NewEncoder(io.Discard, store, false).Encode(ids, 0)
			return err
		}
		total := 2*base.Length + delta.Length
		if err := read(size, total); err != nil {
			t.Fatal("exact including repeat opens", err)
		}
		if err := read(size-1, total); !errors.Is(err, ErrProtocol) {
			t.Fatal("compressed", err)
		}
		if err := read(size, base.Length+delta.Length-1); !errors.Is(err, ErrProtocol) {
			t.Fatal("delta instructions", err)
		}
		if err := read(size, total-1); !errors.Is(err, ErrProtocol) {
			t.Fatal("delta target", err)
		}
	}
}
