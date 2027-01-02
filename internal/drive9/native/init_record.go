package native

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"syscall"
)

// Version 1 is read-only. Version 2 requires a writable mount and the
// publication channel on descriptor 9, exclusively for receive-pack POST.
type initRecord struct {
	Disk                            bool
	DiskLimits                      diskLimits
	Version                         uint8
	Nonce                           [32]byte
	ParentPID, ParentIPC, ParentNet uint64
	Mount                           mountSpec
	Method                          uint8
	Length                          int64
	ProtocolLength                  uint16
}

const (
	advertiseUpload uint8 = iota + 1
	advertiseReceive
	uploadPack
	receivePack
)

func (r initRecord) request(protocol string) (CGI, error) {
	if r.Method == receivePack {
		if r.Version != 2 || r.Mount.Writable != 1 {
			return CGI{}, syscall.EINVAL
		}
	} else if r.Version != 1 || r.Mount.Writable != 0 {
		return CGI{}, syscall.EINVAL
	}
	if r.Nonce == ([32]byte{}) || r.ParentPID == 0 || r.ParentIPC == 0 || r.ParentNet == 0 || r.Mount.ParentMountNS == 0 || int(r.ProtocolLength) != len(protocol) {
		return CGI{}, syscall.EINVAL
	}
	c := CGI{Length: r.Length, Protocol: protocol}
	switch r.Method {
	case advertiseUpload:
		c.Discovery = true
	case advertiseReceive:
		c.Discovery = true
		c.Receive = true
	case receivePack:
		c.Receive = true
	case uploadPack:
	default:
		return CGI{}, syscall.EINVAL
	}
	if !c.Valid() {
		return CGI{}, syscall.EINVAL
	}
	return c, nil
}

func (r initRecord) encode(protocol string) ([]byte, error) {
	if _, err := r.request(protocol); err != nil {
		return nil, err
	}
	var b bytes.Buffer
	if err := binary.Write(&b, binary.BigEndian, r); err != nil {
		return nil, err
	}
	b.WriteString(protocol)
	return b.Bytes(), nil
}

func decodeInit(src io.Reader) (initRecord, CGI, [32]byte, error) {
	var r initRecord
	var digest [32]byte
	h := sha256.New()
	input := io.TeeReader(src, h)
	if err := binary.Read(input, binary.BigEndian, &r); err != nil {
		return initRecord{}, CGI{}, digest, err
	}
	if r.ProtocolLength > 8192 {
		return initRecord{}, CGI{}, digest, syscall.EINVAL
	}
	data := make([]byte, r.ProtocolLength)
	if _, err := io.ReadFull(input, data); err != nil {
		return initRecord{}, CGI{}, digest, err
	}
	if err := requireEOF(input); err != nil {
		return initRecord{}, CGI{}, digest, err
	}
	req, err := r.request(string(data))
	if err != nil {
		return initRecord{}, CGI{}, digest, err
	}
	copy(digest[:], h.Sum(nil))
	return r, req, digest, nil
}

func requireEOF(src io.Reader) error {
	var tail [1]byte
	if _, err := io.ReadFull(src, tail[:]); err != io.EOF {
		return syscall.EINVAL
	}
	return nil
}

func checkAck(src io.Reader, expected [32]byte) error {
	var got [32]byte
	if _, err := io.ReadFull(src, got[:]); err != nil {
		return err
	}
	if got != expected || got == ([32]byte{}) {
		return syscall.EINVAL
	}
	return requireEOF(src)
}

// mountSpec contains no file-channel ticket. The parent opens /dev/fuse
// once and retains a duplicate for the adapter until this step completes.
type mountSpec struct {
	ParentMountNS uint64
	UID, GID      uint32
	Writable      uint8
	TmpBytes      uint64
}

type diskLimits struct {
	FileBytes, MemoryBytes, Processes uint64
}
