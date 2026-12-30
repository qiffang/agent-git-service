package native

import (
	"golang.org/x/sys/unix"
	"testing"
)

func TestStageMounts(t *testing.T) {
	type call struct {
		source, target, typ string
		flags               uintptr
		data                string
	}
	const restricted = unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOEXEC
	for _, rw := range []uint8{0, 1} {
		spec := mountSpec{ParentMountNS: 1, UID: 123, GID: 456, Writable: rw, TmpBytes: 4096}
		flags := uintptr(restricted)
		if rw == 0 {
			flags |= unix.MS_RDONLY
		}
		want := []call{
			{"", "/", "", unix.MS_REC | unix.MS_PRIVATE, ""},
			{gitRoot, gitRoot, "", unix.MS_BIND, ""},
			{"", gitRoot, "", unix.MS_BIND | unix.MS_REMOUNT | unix.MS_NODEV | unix.MS_NOSUID | unix.MS_RDONLY, ""},
			{"tmpfs", gitRoot + "/tmp", "tmpfs", restricted, "mode=0700,uid=123,gid=456,size=4096"},
			{"ags", gitRoot + "/repo.git", "fuse", flags, "fd=3,rootmode=40000,user_id=123,group_id=456"},
		}
		if rw == 1 {
			last := want[len(want)-1]
			want[len(want)-1] = call{"tmpfs", gitRoot + "/run/ags", "tmpfs", restricted, "mode=0700,uid=123,gid=456,size=4096"}
			want = append(want, last)
		}
		for fail := -1; fail < len(want); fail++ {
			n := 0
			err := spec.stage(2, 3, func(a, b, c string, f uintptr, d string) error {
				if n >= len(want) || want[n] != (call{a, b, c, f, d}) {
					t.Fatalf("mount %d", n)
				}
				n++
				if n-1 == fail {
					return unix.EIO
				}
				return nil
			})
			if fail < 0 && (err != nil || n != len(want)) || fail >= 0 && (err != unix.EIO || n != fail+1) {
				t.Fatalf("step %d count %d err %v", fail, n, err)
			}
		}
	}
}

func TestRejectMountBeforePropagation(t *testing.T) {
	for _, tc := range []struct {
		s  mountSpec
		ns uint64
		fd int
	}{
		{mountSpec{1, 1, 1, 1, 4096}, 1, 3},
		{mountSpec{0, 1, 1, 1, 4096}, 2, 3},
		{mountSpec{1, 1, 1, 1, 4096}, 0, 3},
		{mountSpec{1, 1, 1, 1, 4096}, 2, 2},
		{mountSpec{1, 0, 1, 1, 4096}, 2, 3},
		{mountSpec{1, 1, 0, 1, 4096}, 2, 3},
		{mountSpec{1, 1, 1, 2, 4096}, 2, 3},
		{mountSpec{1, 1, 1, 1, 0}, 2, 3},
		{mountSpec{1, ^uint32(0), 1, 1, 4096}, 2, 3},
		{mountSpec{1, 1, ^uint32(0), 1, 4096}, 2, 3},
		{mountSpec{1, 1, 1, 1, 1 << 63}, 2, 3},
	} {
		if tc.s.stage(tc.ns, tc.fd, nil) == nil {
			t.Fatal(tc)
		}
	}
}

func TestRuntimeRejectsRootIdentity(t *testing.T) {
	for _, s := range []mountSpec{{UID: 0, GID: 1}, {UID: 1, GID: 0}, {UID: ^uint32(0), GID: 1}, {UID: 1, GID: ^uint32(0)}} {
		if err := s.enterRuntime(); err != unix.EPERM {
			t.Fatal(err)
		}
		if err := s.checkIdentity(); err != unix.EPERM {
			t.Fatal(err)
		}
	}
}
