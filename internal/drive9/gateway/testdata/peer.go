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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
	checkUpload(ctx, client, start.Scope, start.Limits)
	checkPack(ctx, client, start.Scope, start.Limits, "e", "invalid_request_body")
	checkPack(ctx, client, start.Scope, start.Limits, "f", "payload_too_large")
	checkPack(ctx, client, start.Scope, start.Limits, "d", "")
}

func checkUpload(ctx context.Context, client git.AGSGatewayClient, scope *pb.WorkspaceScope, limits *pb.SessionLimits) {
	id := strings.Repeat("c", 64)
	binding, e := git.FormatSessionBinding(id, "t", "ws", 1)
	check(e)
	signed, e := git.AttachOutgoingAGSMetadata(ctx, "interop-test-only", binding)
	check(e)
	stream, e := client.Handle(signed)
	check(e)
	next := func() *pb.AGSFrame { f, e := stream.Recv(); check(e); return f }
	start := &pb.SessionStart{ProtocolVersion: 1, SessionId: id, OpId: "upload", Scope: scope, Limits: limits, Principal: &pb.VerifiedPrincipal{SubjectType: "workspace_owner", SubjectId: "drive9_owner:ws", Space: "space"}}
	start.Principal.AllowedActions = []string{"read"}
	start.Principal.WorkspaceReadOnly = true
	start.HttpRequest = &pb.HttpRequestMeta{Method: "POST", Path: "/space/repo.git/git-upload-pack", ContentLength: -1, HasBody: true, Headers: map[string]*pb.HeaderValues{
		"Content-Type": {Values: []string{"application/x-git-upload-pack-request"}},
		"Git-Protocol": {Values: []string{"version=2"}},
	}}
	check(stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_Start{Start: start}}))
	require(next().GetStarted().GetMetaAuthEpoch() == 9)
	require(next().GetHttpBodyCredit().GetChunks() > 0)
	b := next().GetBindRepo()
	require(b.GetRepoId() == "2" && b.Slot == pb.RepoSlot_REPO_SLOT_PRIMARY && b.Mode == pb.AccessMode_ACCESS_MODE_READ_ONLY && !b.CreateIfMissing && b.OpId == "upload")
	check(stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_BindRepoResponse{BindRepoResponse: &pb.BindRepoResponse{ReqSeq: b.ReqSeq, Slot: b.Slot, ReadSnapshotGen: 1, RootAttr: &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_DIR, LocalNodeId: "root"}}}}))
	check(stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_HttpBody{HttpBody: &pb.HttpBodyChunk{Data: []byte("0014command=ls-refs\n00010000"), Eof: true}}}))
	head := next().GetHttpResponseHead()
	require(head.GetStatusCode() == 200 && head.Headers["Content-Type"].Values[0] == "application/x-git-upload-pack-result")
	var result strings.Builder
	for {
		ch := next().GetHttpResponseChunk()
		require(ch != nil && result.Len()+len(ch.Data) <= 4)
		result.Write(ch.Data)
		if ch.Eof {
			break
		}
	}
	require(result.String() == "0000" && next().GetFinish().GetCompleted())
	_, e = stream.Recv()
	require(e == io.EOF)
}

func checkPack(ctx context.Context, client git.AGSGatewayClient, scope *pb.WorkspaceScope, limits *pb.SessionLimits, digit, cancelReason string) {
	pack, e := os.ReadFile(os.Args[2])
	check(e)
	require(strings.HasPrefix(string(pack), "PACK"))
	old, oid, ref := strings.Repeat("0", 40), os.Args[3], "refs/heads/topic"
	line := old + " " + oid + " " + ref + "\x00report-status-v2 atomic\n"
	raw := fmt.Sprintf("%04x%s0000", len(line)+4, line) + string(pack)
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
	id := strings.Repeat(digit, 64)
	binding, e := git.FormatSessionBinding(id, "t", "ws", 1)
	check(e)
	signed, e := git.AttachOutgoingAGSMetadata(ctx, "interop-test-only", binding)
	check(e)
	stream, e := client.Handle(signed)
	check(e)
	next := func() *pb.AGSFrame { f, e := stream.Recv(); check(e); return f }
	start := &pb.SessionStart{ProtocolVersion: 1, SessionId: id, OpId: "pack", Scope: scope, Limits: limits,
		Principal:   &pb.VerifiedPrincipal{SubjectType: "workspace_owner", SubjectId: "drive9_owner:ws", Space: "space", AllowedActions: []string{"read", "write"}},
		HttpRequest: &pb.HttpRequestMeta{Method: "POST", Path: req.URL.Path, ContentLength: int64(len(data)), HasBody: true, Headers: map[string]*pb.HeaderValues{"Content-Type": {Values: []string{"application/x-git-receive-pack-request"}}}}, PushIntent: intent}
	if cancelReason != "" {
		start.OpId = "pack_" + digit
		start.HttpRequest.ContentLength = -1
	}
	check(stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_Start{Start: start}}))
	require(next().GetStarted().GetMetaAuthEpoch() == 9)
	require(next().GetHttpBodyCredit().GetChunks() >= 2)
	// Do not deliver the pack until the frozen prefix has triggered binding.
	split := len(data) - len(pack)
	check(stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_HttpBody{HttpBody: &pb.HttpBodyChunk{Data: data[:split]}}}))
	frame := next()
	for frame.GetHttpBodyCredit() != nil {
		frame = next()
	}
	b := frame.GetBindRepo()
	require(b.GetRepoId() == "2" && b.Slot == pb.RepoSlot_REPO_SLOT_PRIMARY && b.Mode == pb.AccessMode_ACCESS_MODE_READ_WRITE && !b.CreateIfMissing && b.OpId == start.OpId)
	check(stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_BindRepoResponse{BindRepoResponse: &pb.BindRepoResponse{ReqSeq: b.ReqSeq, Slot: b.Slot, WriteGeneration: 2, RootAttr: &pb.FileAttr{Kind: pb.NodeKind_NODE_KIND_DIR, LocalNodeId: "root"}}}}))
	if cancelReason != "" {
		// Model a body error after binding but before EOF. No publication,
		// HTTP response or successful Finish is valid on this stream.
		check(stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_Cancel{Cancel: &pb.RevokeOrCancel{Reason: cancelReason}}}))
		for {
			f, err := stream.Recv()
			if err != nil {
				require(status.Code(err) == codes.Aborted)
				return
			}
			require(f.GetHttpBodyCredit() != nil)
		}
	}
	check(stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_HttpBody{HttpBody: &pb.HttpBodyChunk{Data: data[split:], Eof: true}}}))
	q := next().GetFsRequest()
	op := q.GetPublishRefs()
	require(op.GetSource() == "proc_receive" && op.Atomic && len(op.Updates) == 1 && q.MutSeq == 1 && q.Slot == b.Slot && q.ReqSeq > b.ReqSeq)
	u := op.Updates[0]
	require(u.RefName == ref && u.OldOid == old && u.NewOid == oid)
	check(stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_FsResponse{FsResponse: &pb.FsResponse{ReqSeq: q.ReqSeq, MutSeq: q.MutSeq, RefStatuses: []*pb.RefPublishStatus{{RefName: ref, Ok: true, CommittedOid: oid}}}}}))
	head := next().GetHttpResponseHead()
	require(head.GetStatusCode() == 200 && head.Headers["Content-Type"].Values[0] == "application/x-git-receive-pack-result")
	ch := next().GetHttpResponseChunk()
	require(ch.GetEof() && string(ch.Data) == "000eunpack ok\n0018ok refs/heads/topic\n0000")
	require(next().GetFinish().GetCompleted())
	_, e = stream.Recv()
	require(e == io.EOF)
}
