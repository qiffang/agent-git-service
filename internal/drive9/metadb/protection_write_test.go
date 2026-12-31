package metadb

import (
	"context"
	"crypto/hkdf"
	"crypto/sha256"
	"strings"
	"testing"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type protectionRPC struct {
	pb.Drive9GitBackendClient
	t     *testing.T
	rows  *ownerRows
	mode  string
	calls int
}

func (c *protectionRPC) CoordinateAuthEpoch(_ context.Context, r *pb.CoordinateAuthEpochRequest, _ ...grpc.CallOption) (*pb.CoordinateAuthEpochResponse, error) {
	c.calls++
	if c.rows.epoch != 8 || c.rows.result != "pending" || r.ChangeId != "policy:op" {
		c.t.Fatal("RPC before commit")
	}
	switch c.mode {
	case "permanent":
		return nil, status.Error(codes.FailedPrecondition, "ERR_SCOPE_TERMINAL: missing")
	case "transient":
		return nil, status.Error(codes.FailedPrecondition, "unknown")
	case "signature":
		return nil, status.Error(codes.PermissionDenied, "ERR_SCOPE_TERMINAL: invalid")
	case "deleted":
		return &pb.CoordinateAuthEpochResponse{FsDeleted: true}, nil
	}
	return &pb.CoordinateAuthEpochResponse{DataAuthEpoch: 2}, nil
}
func TestProtectionWriteStream(t *testing.T) {
	key, err := hkdf.Key(sha256.New, []byte("fixture"), nil, "drive9:ags-session-signing-v1", 32)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		code   int32
		result string
	}{
		{"put", 200, "done"}, {"delete", 204, "done"}, {"missing protection", 404, ""}, {"busy", 409, ""}, {"invalid", 422, ""}, {"readonly", 403, ""}, {"permanent", 403, "terminal"}, {"deleted", 403, "terminal"}, {"signature", 503, "pending"}, {"transient", 503, "pending"}, {updatePolicyJob, 503, "pending"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, f := fixture(t, tc.name)
			store.wakeCh = make(chan struct{}, 1)
			d := &ownerRows{epoch: 7, owner: 9, user: 9, enabled: true, login: "owner-gs1", fullName: "owner-gs1/demo", repo: reservation{id: 10, op: "create:old", ready: true}}
			f.owner = d
			a, err := store.SmartAuthority()
			if err != nil {
				t.Fatal(err)
			}
			backend := &protectionRPC{t: t, rows: d, mode: tc.name}
			ep, err := (gateway.Transport{}).SmartEndpoints("fixture", a, "localhost:12345", func(ctx context.Context, op *gateway.Operation, s *gateway.Server, _ pb.Drive9GitBackendClient) error {
				r, e := gateway.RESTSession(op.Start())
				if e != nil {
					return e
				}
				return a.writeProtection(ctx, op, r, s, backend)
			})
			if err != nil {
				t.Fatal(err)
			}
			defer ep.Listener.Stop()
			defer ep.Backend.Close()
			st := ownerStart()
			st.ProtocolVersion = 1
			st.Limits.MaxFrameBytes = 4096
			st.Limits.MaxInflightOps = 1
			st.Limits.MaxPushBytes = 1 << 20
			method, body := "PUT", `{"enforce_admins":true}`
			if tc.name == "delete" || tc.name == "missing protection" {
				method, body = "DELETE", ""
			}
			if tc.name == "invalid" {
				body = `{"restrictions":{"teams":[" "]}}`
			}
			if tc.name == "readonly" {
				st.Principal.WorkspaceReadOnly = true
			}
			st.HttpRequest = &pb.HttpRequestMeta{Method: method, Path: "/api/v3/repos/gs1/demo/branches/next/protection", HasBody: body != "", ContentLength: int64(len(body))}
			w := signedStream(t, st, key, false)
			w.requestBody = body
			if tc.name == "busy" {
				w.bindError = "ERR_REPO_WRITE_BUSY"
			}
			if err = ep.Gateway.Handle(w); err != nil || w.status != tc.code || d.result != tc.result || w.finished != (tc.name != "readonly") {
				t.Fatal(err, w.status, d.result, w.finished)
			}
			if tc.name == "invalid" || tc.name == "readonly" {
				if w.binds != 0 {
					t.Fatal("unexpected bind")
				}
			} else if w.binds != 1 || w.bind.CreateIfMissing || w.bind.Mode != pb.AccessMode_ACCESS_MODE_READ_WRITE || w.bind.RepoId != "10" {
				t.Fatal(w.bind)
			}
			if tc.result == "" {
				if d.epoch != 7 || backend.calls != 0 {
					t.Fatal("unexpected mutation")
				}
			} else if d.epoch != 8 || backend.calls != 1 {
				t.Fatal(d.epoch, backend.calls)
			}
			if (len(store.wakeCh) == 1) != (tc.result == "pending") {
				t.Fatal("wake")
			}
			if tc.code == 204 && len(w.body) != 0 || tc.code == 200 && !strings.Contains(string(w.body), `"enforce_admins":true`) {
				t.Fatal(string(w.body))
			}
		})
	}
}
