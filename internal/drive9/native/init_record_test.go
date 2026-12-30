package native

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"strings"
	"testing"
)

func sampleRecord() initRecord {
	return initRecord{Version: 1, Nonce: [32]byte{7}, ParentPID: 1, ParentIPC: 2, ParentNet: 3, Mount: mountSpec{ParentMountNS: 4, UID: 1000, GID: 1000, TmpBytes: 4096}, Method: advertiseUpload}
}

func TestInitRecord(t *testing.T) {
	for _, method := range []uint8{advertiseUpload, advertiseReceive, uploadPack} {
		for _, p := range []string{"", "version=2:extension=yes", strings.Repeat("a", 8192)} {
			r := sampleRecord()
			r.Method = method
			r.ProtocolLength = uint16(len(p))
			if method == uploadPack {
				r.Length = 45
			}
			data, err := r.encode(p)
			if err != nil {
				t.Fatal(err)
			}
			got, c, digest, err := decodeInit(bytes.NewReader(data))
			if err != nil || got != r || digest != sha256.Sum256(data) || c.Protocol != p || c.Discovery != (method != uploadPack) || c.Receive != (method == advertiseReceive) || c.Length != r.Length {
				t.Fatal("record mismatch", err)
			}
			env := c.Environment()
			if slices.Contains(env, "REQUEST_METHOD=POST") != (method == uploadPack) || slices.Contains(env, "GIT_CONFIG_VALUE_5=true") != (method == advertiseReceive) {
				t.Fatal("wrong environment")
			}
			if checkAck(bytes.NewReader(digest[:]), digest) != nil {
				t.Fatal("ack")
			}
			for _, raw := range [][]byte{data[:1], data[:len(data)-1], append(bytes.Clone(data), 0)} {
				if _, _, _, err := decodeInit(bytes.NewReader(raw)); err == nil {
					t.Fatal("bad frame")
				}
			}
			for _, raw := range [][]byte{digest[:31], make([]byte, 32), append(bytes.Clone(digest[:]), 0)} {
				if checkAck(bytes.NewReader(raw), digest) == nil {
					t.Fatal("bad ack")
				}
			}
		}
	}
}

func TestRejectInitRecord(t *testing.T) {
	for _, change := range []func(*initRecord){
		func(r *initRecord) { r.Version++ },
		func(r *initRecord) { r.Nonce = [32]byte{} },
		func(r *initRecord) { r.ParentNet = 0 },
		func(r *initRecord) { r.ParentPID = 0 },
		func(r *initRecord) { r.ParentIPC = 0 },
		func(r *initRecord) { r.Mount.ParentMountNS = 0 },
		func(r *initRecord) { r.Mount.Writable = 1 },
		func(r *initRecord) { r.Method = 4 },
		func(r *initRecord) { r.Method = uploadPack },
		func(r *initRecord) { r.Length = -1 },
		func(r *initRecord) { r.Length = 1 },
		func(r *initRecord) { r.ProtocolLength = 8193 },
	} {
		r := sampleRecord()
		change(&r)
		var raw bytes.Buffer
		if err := binary.Write(&raw, binary.BigEndian, r); err != nil {
			t.Fatal(err)
		}
		if _, err := r.encode(""); err == nil {
			t.Fatal("bad encode", r)
		}
		if _, _, _, err := decodeInit(&raw); err == nil {
			t.Fatal("bad decode", r)
		}
	}
	for _, p := range []string{"\x00", "\n", "\x7f", "\xff", strings.Repeat("a", 8193)} {
		if (CGI{Discovery: true, Protocol: p}).Environment() != nil {
			t.Fatal("protocol")
		}
	}
}

func TestReceiveRecordModes(t *testing.T) {
	for _, version := range []uint8{1, 2, 3} {
		for _, writable := range []uint8{0, 1, 2} {
			for _, method := range []uint8{advertiseUpload, advertiseReceive, uploadPack, receivePack, 5} {
				r := sampleRecord()
				r.Version, r.Mount.Writable, r.Method = version, writable, method
				if method >= uploadPack {
					r.Length = 100
				}
				valid := version == 1 && writable == 0 && method < receivePack || version == 2 && writable == 1 && method == receivePack
				var b bytes.Buffer
				if err := binary.Write(&b, binary.BigEndian, r); err != nil {
					t.Fatal(err)
				}
				_, req, _, err := decodeInit(&b)
				if (err == nil) != valid || valid && (req.Receive && !req.Discovery) != (method == receivePack) {
					t.Fatal(r, err)
				}
			}
		}
	}
}
