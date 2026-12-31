package gateway

import (
	"context"
	"strings"
	"testing"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
)

func TestRESTBodyLimits(t *testing.T) {
	const path = "/api/v3/repos/space/demo"
	const small = 64 << 10
	const large = 256 << 10
	for _, tc := range []struct {
		method, path   string
		length         int64
		chunks         []string
		status, credit int
	}{
		{"PUT", path + "/pulls/1/merge", 0, []string{""}, 200, 0},
		{"PUT", path + "/pulls/1/merge", -1, []string{" "}, 400, 0},
		{"PUT", path + "/branches/main/protection", 0, []string{""}, 400, 0},
		{"POST", path + "/pulls", 0, []string{""}, 400, 0},
		{"POST", "/api/v3/user/repos", small + 1, nil, 413, 0},
		{"DELETE", path + "/branches/main/protection", 1, nil, 400, 0},
		{"DELETE", path + "/git/refs/heads/main", -1, []string{"x"}, 400, 0},
		{"DELETE", path + "/git/refs/heads/main", -1, []string{""}, 200, 0},
		{"POST", path + "/git/refs", -1, []string{"{"}, 400, 0},
		{"PATCH", path + "/git/refs/heads/main", -1, []string{"{}" + strings.Repeat(" ", small-2), ""}, 200, 1},
		{"PUT", path + "/branches/main/protection", -1, []string{strings.Repeat("x", small+1)}, 413, 0},
		{"POST", path + "/pulls", -1, []string{"{}" + strings.Repeat(" ", large-2)}, 200, 0},
		{"POST", path + "/pulls", -1, []string{strings.Repeat(" ", large), "x"}, 413, 1},
	} {
		s, w, _, st := setup(t, func(ctx context.Context, op *Operation) error {
			data, status, err := op.ReadRESTBody()
			if err != nil {
				return err
			}
			if status == 0 {
				status = 200
				want := strings.Join(tc.chunks, "")
				if tc.path == path+"/pulls/1/merge" && want == "" {
					want = "{}"
				}
				if string(data) != want {
					t.Error("body mismatch")
				}
			} else if data != nil {
				t.Error("returned invalid body")
			}
			return op.RespondREST(status, nil)
		})
		st.HttpRequest = &pb.HttpRequestMeta{Method: tc.method, Path: tc.path, HasBody: true, ContentLength: tc.length}
		st.Limits.MaxFrameBytes = large
		st.Limits.MaxPushBytes = large * 2
		next := func() *pb.AGSFrame {
			select {
			case f := <-w.out:
				return f
			case <-w.ctx.Done():
				t.Fatal("timeout", tc.path)
				return nil
			}
		}
		done := run(s, w)
		if next().GetStarted() == nil || next().GetHttpBodyCredit().GetChunks() != 4 {
			t.Fatal("initial credit")
		}
		for i, data := range tc.chunks {
			w.body(data, i == len(tc.chunks)-1 && tc.status != 413 && !(tc.method == "DELETE" && tc.status == 400))
			if i < tc.credit && next().GetHttpBodyCredit().GetChunks() != 1 {
				t.Fatal("missing credit")
			}
		}
		if err := <-done; err != nil {
			t.Fatal(tc.path, err)
		}
		head := next().GetHttpResponseHead()
		if int(head.GetStatusCode()) != tc.status || !next().GetHttpResponseChunk().GetEof() || !next().GetFinish().GetCompleted() || len(w.out) != 0 {
			t.Fatal(tc.path, head)
		}
	}
}
