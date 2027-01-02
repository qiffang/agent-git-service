package repofs

import (
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

func TestDirectoryBudget(t *testing.T) {
	for _, tc := range []struct {
		total, width, cursor int
		want                 error
	}{
		{65536, 8, 8, nil}, {65537, 8, 8, syscall.EOVERFLOW},
		{129, 255, 4096, nil}, {129, 256, 4096, syscall.EIO}, {129, 255, 4097, syscall.EOVERFLOW},
	} {
		offset := 0
		f, _ := New(t.Context(), call(func(req *pb.FsRequest) *pb.FsResponse {
			page := &pb.FsResponse{}
			for range min(tc.total-offset, 128) {
				id := strconv.Itoa(offset)
				page.Entries = append(page.Entries, &pb.DirEntry{Name: strings.Repeat("0", tc.width-len(id)) + id, Attr: &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_FILE}})
				offset++
			}
			if offset < tc.total {
				id := strconv.Itoa(offset)
				page.NextCursor = strings.Repeat("x", tc.cursor-len(id)) + id
			}
			return page
		}), 256<<10, false)
		list, e := f.ReadDir(".")
		if e != tc.want || e != nil && list != nil || e == nil && len(list) != tc.total {
			t.Fatalf("%+v returned %d, %v", tc, len(list), e)
		}
	}
}
