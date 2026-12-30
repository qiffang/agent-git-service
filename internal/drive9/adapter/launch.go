package adapter

import (
	"encoding/binary"
	"io"
	"log"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/ngaut/agent-git-service/internal/drive9/filepipe"
)

// Launch is a fixed-size private pipe record. The writer closes its end
// after sending one record. No path or workspace selector is accepted.
type Launch struct {
	Ticket                   filepipe.Ticket
	Frame, IDBytes, UID, GID uint32
	Writable                 uint8
}

// ValidIdentity checks the deployment fields shared by all launches.
func ValidIdentity(uid, gid, idBytes uint32) bool {
	return uid != 0 && gid != 0 && uid != ^uint32(0) && gid != ^uint32(0) && idBytes > 0 && idBytes <= 1<<31-1
}

func (l Launch) Options() (*fs.Options, error) {
	if l.Ticket == (filepipe.Ticket{}) || !ValidIdentity(l.UID, l.GID, l.IDBytes) || l.Frame < 4096 || l.Frame > 256<<10 || l.Writable > 1 {
		return nil, syscall.EINVAL
	}
	zero := time.Duration(0)
	quiet := log.New(io.Discard, "", 0)
	return &fs.Options{
		UID: l.UID, GID: l.GID, NullPermissions: true,
		AttrTimeout: &zero, EntryTimeout: &zero, NegativeTimeout: &zero,
		Logger: quiet,
		MountOptions: fuse.MountOptions{MaxWrite: int(l.Frame), MaxReadAhead: int(l.Frame), MaxBackground: 8, DisableXAttrs: true, SingleThreaded: true, Logger: quiet,
			DisabledCapabilities: fuse.CAP_WRITEBACK_CACHE | fuse.CAP_PARALLEL_DIROPS | fuse.CAP_PASSTHROUGH | fuse.CAP_ALLOW_IDMAP},
	}, nil
}

func (l Launch) Write(w io.Writer) error {
	if _, e := l.Options(); e != nil {
		return e
	}
	return binary.Write(w, binary.BigEndian, l)
}

func ReadLaunch(r io.Reader) (Launch, error) {
	var l Launch
	if err := binary.Read(r, binary.BigEndian, &l); err != nil {
		return Launch{}, err
	}
	var tail [1]byte
	if n, e := io.ReadFull(r, tail[:]); n != 0 || e != io.EOF {
		return Launch{}, syscall.EINVAL
	}
	if _, e := l.Options(); e != nil {
		return Launch{}, e
	}
	return l, nil
}
