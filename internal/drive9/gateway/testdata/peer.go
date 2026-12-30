// Run by TestDrive9Peer under the Drive9 module. No storage or SQL required.
package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	git "github.com/mem9-ai/drive9/pkg/gitservice"
	pb "github.com/mem9-ai/drive9/pkg/protocol/agsv1"
)

func check(e error) {
	if e != nil {
		panic(e)
	}
}
func require(ok bool) {
	if !ok {
		panic("unexpected gateway frame")
	}
}
func main() {
	conn, client, e := git.DialAGSGateway(os.Args[1], git.AGSTLSOptions{})
	check(e)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	line := strings.Repeat("1", 40) + " " + strings.Repeat("0", 40) + " refs/heads/main\x00report-status-v2 atomic delete-refs\n"
	raw := fmt.Sprintf("%04x%s0000", len(line)+4, line)
	req, e := http.NewRequest("POST", "http://localhost/space/repo.git/git-receive-pack", strings.NewReader(raw))
	check(e)
	peek, intent, code, msg := git.FreezeReceivePack(req, 4096)
	if code != 0 {
		panic(msg)
	}
	defer peek.Close()
	data, e := io.ReadAll(peek.Body)
	check(e)
	require(string(data) == raw)
	id := strings.Repeat("a", 64)
	binding, e := git.FormatSessionBinding(id, "t", "ws", 1)
	check(e)
	for _, bad := range []bool{true, false} {
		token := "interop-test-only"
		if bad {
			token = "different-test-key"
		}
		signed, e := git.AttachOutgoingAGSMetadata(ctx, token, binding)
		check(e)
		stream, e := client.Handle(signed)
		check(e)
		start := &pb.SessionStart{ProtocolVersion: 1, SessionId: id, OpId: "op_1", Scope: &pb.WorkspaceScope{TenantId: "t", FsId: "ws", FsGeneration: 1, DataAuthEpoch: 2}, Principal: &pb.VerifiedPrincipal{SubjectType: "credential_lineage", SubjectId: "tidbcloud_iam:user", Space: "space", AllowedActions: []string{"read", "write"}}, Limits: &pb.SessionLimits{DeadlineUnixMs: time.Now().Add(time.Minute).UnixMilli(), MaxFrameBytes: git.DefaultMaxFrameBytes, MaxInflightOps: git.DefaultMaxInflightOps, MaxPushBytes: 4096}, HttpRequest: &pb.HttpRequestMeta{Method: "POST", Path: req.URL.Path, ContentLength: int64(len(data)), HasBody: true}, PushIntent: intent}
		check(stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_Start{Start: start}}))
		next := func() *pb.AGSFrame { f, e := stream.Recv(); check(e); return f }
		if bad {
			require(next().GetRejected().GetHttpStatus() == 403)
		} else {
			require(next().GetStarted().GetMetaAuthEpoch() == 9)
			require(next().GetHttpBodyCredit().GetChunks() > 0)
			check(stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_HttpBody{HttpBody: &pb.HttpBodyChunk{Data: data, Eof: true}}}))
			f := next()
			for f.GetHttpBodyCredit() != nil {
				f = next()
			}
			b := f.GetBindRepo()
			require(b.GetRepoId() == "2" && b.RepoName == "repo" && b.OpId == start.OpId && b.Mode == pb.AccessMode_ACCESS_MODE_READ_WRITE)
			check(stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_BindRepoResponse{BindRepoResponse: &pb.BindRepoResponse{ReqSeq: b.ReqSeq, Slot: b.Slot, WriteGeneration: 1, RootAttr: &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_DIR, LocalNodeId: "root"}}}}))
			q := next().GetFsRequest()
			require(q.GetStat().GetRelPath() == "HEAD" && q.MutSeq == 0 && q.Slot == b.Slot && q.ReqSeq > b.ReqSeq)
			check(stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_FsResponse{FsResponse: &pb.FsResponse{ReqSeq: q.ReqSeq, Attr: &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_FILE, LocalNodeId: "file", Size: 21}}}}))
			require(next().GetHttpResponseHead().GetStatusCode() == 200)
			chunk := next().GetHttpResponseChunk()
			require(chunk.GetEof() && string(chunk.Data) == "fixture")
			require(next().GetFinish().GetCompleted())
		}
		_, e = stream.Recv()
		require(e == io.EOF)
	}

	id = strings.Repeat("b", 64)
	binding, e = git.FormatSessionBinding(id, "t", "ws", 1)
	check(e)
	signed, e := git.AttachOutgoingAGSMetadata(ctx, "interop-test-only", binding)
	check(e)
	stream, e := client.Handle(signed)
	check(e)
	start := &pb.SessionStart{
		ProtocolVersion: 1, SessionId: id, OpId: "first", Scope: &pb.WorkspaceScope{TenantId: "t", FsId: "ws", FsGeneration: 1, DataAuthEpoch: 2},
		Principal:   &pb.VerifiedPrincipal{SubjectType: "workspace_owner", SubjectId: "drive9_owner:ws", Space: "space", AllowedActions: []string{"read", "write", "create"}},
		Limits:      &pb.SessionLimits{DeadlineUnixMs: time.Now().Add(time.Minute).UnixMilli(), MaxFrameBytes: git.DefaultMaxFrameBytes, MaxInflightOps: git.DefaultMaxInflightOps, MaxPushBytes: 4096},
		HttpRequest: &pb.HttpRequestMeta{Method: "GET", Path: "/space/repo.git/info/refs", RawQuery: "service=git-receive-pack"},
	}
	check(stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_Start{Start: start}}))
	next := func() *pb.AGSFrame { f, e := stream.Recv(); check(e); return f }
	require(next().GetStarted().GetMetaAuthEpoch() == 9)
	b := next().GetBindRepo()
	require(b.GetCreateIfMissing() && b.Mode == pb.AccessMode_ACCESS_MODE_READ_WRITE && b.OpId == "create:first" && b.RepoId == "2" && b.Slot == pb.RepoSlot_REPO_SLOT_PRIMARY)
	check(stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_BindRepoResponse{BindRepoResponse: &pb.BindRepoResponse{ReqSeq: b.ReqSeq, Slot: b.Slot, WriteGeneration: 1, RootAttr: &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_DIR, LocalNodeId: "root"}}}}))
	q := next().GetFsRequest()
	require(q.GetStat().GetRelPath() == "HEAD" && q.MutSeq == 0 && q.ReqSeq > b.ReqSeq && q.Slot == b.Slot)
	check(stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_FsResponse{FsResponse: &pb.FsResponse{ReqSeq: q.ReqSeq, Attr: &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_FILE, LocalNodeId: "file", Size: 21}}}}))
	require(next().GetHttpResponseHead().GetStatusCode() == 200)
	chunk := next().GetHttpResponseChunk()
	require(chunk.GetEof() && string(chunk.Data) == "discovery")
	require(next().GetFinish().GetCompleted())
	_, e = stream.Recv()
	require(e == io.EOF)
}
