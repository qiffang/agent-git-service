package native

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// Read the anonymous device number without doing I/O on an unserved
// FUSE mount. Only the fixed repository mount is accepted.
func connectionID(src io.Reader, target string) (uint32, error) {
	scan := bufio.NewScanner(src)
	var id uint32
	for scan.Scan() {
		left, right, ok := strings.Cut(scan.Text(), " - ")
		fields := strings.Fields(left)
		if !ok || len(fields) < 6 {
			return 0, syscall.EINVAL
		}
		if fields[4] != target {
			continue
		}
		typ := strings.Fields(right)
		minor, ok := strings.CutPrefix(fields[2], "0:")
		n, err := strconv.ParseUint(minor, 10, 20)
		if !ok || err != nil || n == 0 || minor != strconv.FormatUint(n, 10) || id != 0 || fields[3] != "/" || len(typ) < 3 || typ[0] != "fuse" || typ[1] != "ags" {
			return 0, syscall.EINVAL
		}
		id = uint32(n)
	}
	if err := scan.Err(); err != nil {
		return 0, err
	}
	if id == 0 {
		return 0, syscall.ENOENT
	}
	return id, nil
}

func mountReady(digest [32]byte, id uint32) []byte {
	return binary.BigEndian.AppendUint32(digest[:], id)
}
func readMountReady(src io.Reader, expected [32]byte) (uint32, error) {
	var digest [32]byte
	if _, err := io.ReadFull(src, digest[:]); err != nil {
		return 0, err
	}
	if digest != expected || digest == ([32]byte{}) {
		return 0, syscall.EINVAL
	}
	var id uint32
	if err := binary.Read(src, binary.BigEndian, &id); err != nil {
		return 0, err
	}
	if id == 0 || id >= 1<<20 {
		return 0, syscall.EINVAL
	}
	return id, requireEOF(src)
}

// A missing directory is evidence only after a positive observation.
type connectionWatch struct {
	handles  []io.Closer
	claimed  atomic.Bool
	parent   func() error
	closeDir func() error
	exists   func(uint32) (bool, error)
	pending  bool
	id       uint32
}

func (w *connectionWatch) observe(id uint32) error {
	ok, err := w.exists(id)
	if err != nil {
		return err
	}
	if !ok {
		return ErrResidual
	}
	w.id = id
	if w.parent != nil {
		return w.parent()
	}
	return nil
}
func (w *connectionWatch) verifyGone() (err error) {
	if w.parent != nil {
		defer func() { err = errors.Join(err, w.parent()) }()
	}
	if w.closeDir != nil {
		defer func() { err = errors.Join(err, w.closeDir()) }()
	}
	if !w.pending {
		return nil
	}
	if w.id == 0 {
		return ErrResidual
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		present, err := w.exists(w.id)
		if err != nil {
			return err
		}
		if !present {
			return nil
		}
		if !time.Now().Before(deadline) {
			return ErrResidual
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Only the private init may mount at or below the immutable runtime path.
// Do not stat the mount targets: the adapter may not be serving yet.
func checkParentMounts(src io.Reader, root string) error {
	scan := bufio.NewScanner(src)
	seenRoot := false
	for scan.Scan() {
		left, right, ok := strings.Cut(scan.Text(), " - ")
		fields := strings.Fields(left)
		if !ok || len(fields) < 6 || len(strings.Fields(right)) < 3 || !strings.HasPrefix(fields[4], "/") {
			return syscall.EINVAL
		}
		target := fields[4]
		if target == root || strings.HasPrefix(target, root+"/") {
			return ErrResidual
		}
		if target == "/" {
			seenRoot = true
		}
	}
	if err := scan.Err(); err != nil {
		return err
	}
	if !seenRoot {
		return syscall.EINVAL
	}
	return nil
}

// Track the actual Go objects, not descriptor numbers that the OS may
// reuse for another job. Only the launcher adds entries, before it joins.
func (w *connectionWatch) track(handles ...io.Closer) {
	if w != nil {
		w.handles = append(w.handles, handles...)
	}
}

func (w *connectionWatch) verifyHandles() error {
	for _, h := range w.handles {
		switch f := h.(type) {
		case *os.File:
			if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) {
				return errors.Join(ErrResidual, err)
			}
		case *net.UnixConn:
			raw, err := f.SyscallConn()
			if err != nil {
				return errors.Join(ErrResidual, err)
			}
			if err = raw.Control(func(uintptr) {}); !errors.Is(err, net.ErrClosed) {
				return errors.Join(ErrResidual, err)
			}
		default:
			return ErrResidual
		}
	}
	return nil
}
