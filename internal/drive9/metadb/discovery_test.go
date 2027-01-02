package metadb

import (
	"context"
	"errors"
	"math"
	"testing"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
	"github.com/ngaut/agent-git-service/internal/drive9/receive"
	"google.golang.org/grpc"
)

type creationBackend struct {
	pb.Drive9GitBackendClient
	t        *testing.T
	expected string
	code     string
	outcome  pb.OperationOutcome
	calls    int
}

func (b *creationBackend) QueryOperationResult(_ context.Context, r *pb.QueryOperationResultRequest, _ ...grpc.CallOption) (*pb.QueryOperationResultResponse, error) {
	b.calls++
	if r.OpId != b.expected || r.FsId != "ws" || r.TenantId != "t" || r.FsGeneration != 3 {
		b.t.Fatal(r)
	}
	return &pb.QueryOperationResultResponse{Outcome: b.outcome, ErrorCode: b.code}, nil
}
func creationSetup(t *testing.T) (*discovery, *fake, *pb.SessionStart, *creationBackend) {
	s, f := fixture(t, "")
	f.owner = &ownerRows{epoch: 7, next: 9, repoNext: 11}
	a, _ := s.WithPolicy(&enrollmentPolicy{fake: f})
	start := ownerStart()
	if _, e := a.Admit(t.Context(), start); e != nil {
		t.Fatal(e)
	}
	server, e := gateway.New("test", a, func(context.Context, *gateway.Operation) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	b := &creationBackend{t: t, expected: "create:old"}
	return &discovery{a: a, server: server, backend: b}, f, start, b
}

func TestCreationReservation(t *testing.T) {
	for _, tc := range []string{"new", "ready", "commit", "abort", "expired", "unknown", "peerRepo", "stale", "revoke", "overflow", "invalid", "clone", "same attempt", insertRepo, incrementSequence, retryRepo, finishRepo, insertBusinessRepo} {
		t.Run(tc, func(t *testing.T) {
			d, f, start, b := creationSetup(t)
			ctx := t.Context()
			f.fail = tc
			row := f.owner
			calls := 0
			switch tc {
			case "ready", "commit", "abort", "expired", "unknown", "same attempt", retryRepo, finishRepo, insertBusinessRepo:
				row.repo = reservation{id: 10, op: b.expected, ready: tc == "ready"}
				if !row.repo.ready {
					calls = 1
				}
				b.outcome = pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED
				switch tc {
				case "same attempt":
					row.repo.op = "create:op"
					b.expected = row.repo.op
					fallthrough
				case "abort", retryRepo:
					b.outcome = pb.OperationOutcome_OPERATION_OUTCOME_ABORTED
				case "expired":
					b.code = "ERR_OPERATION_EXPIRED"
					fallthrough
				case "unknown":
					b.outcome = pb.OperationOutcome_OPERATION_OUTCOME_UNKNOWN
				}
			case "invalid":
				row.repo = reservation{id: 10, op: "bad"}
			case "overflow":
				row.repoNext = math.MaxInt64
			case "clone":
				start.HttpRequest.RawQuery = "service=git-upload-pack"
			case "peerRepo":
				calls = 1
				b.expected = "create:peer"
				b.outcome = pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED
			}
			before := *row
			req, e := d.ResolveRepository(ctx, start, 7, 1)
			if b.calls != calls {
				t.Fatal(b.calls)
			}
			switch tc {
			case "new", "stale", "revoke", "abort", "expired":
				if e != nil || !req.CreateIfMissing || req.Mode != pb.AccessMode_ACCESS_MODE_READ_WRITE || req.OpId != "create:op" || req.DefaultBranch != "refs/heads/main" || row.repo.ready || row.repo.op != req.OpId {
					t.Fatal(req, e, row)
				}
				if tc == "abort" || tc == "expired" {
					if req.RepoId != "10" || row.repoNext != 11 {
						t.Fatal(row)
					}
				} else if req.RepoId != "11" || row.repoNext != 12 {
					t.Fatal(row)
				}
				if tc == "stale" {
					row.repo.op = "create:other"
				}
				if tc == "revoke" {
					row.epoch++
				}
				e = d.transition(ctx, true)
				if tc == "stale" || tc == "revoke" {
					want := errState
					if tc == "revoke" {
						want = gateway.ErrDenied
					}
					if !errors.Is(e, want) || row.repo.ready {
						t.Fatal(e, row)
					}
				} else if e != nil || !row.repo.ready {
					t.Fatal(e, row)
				}
			case "ready", "commit", "peerRepo":
				if e != nil || req.CreateIfMissing || req.Mode != pb.AccessMode_ACCESS_MODE_READ_ONLY || !row.repo.ready || tc != "peerRepo" && req.RepoId != "10" || tc == "peerRepo" && req.RepoId != "11" {
					t.Fatal(req, e, row)
				}
			default:
				if e == nil || req != nil || *row != before {
					t.Fatal(req, e, row)
				}
				if tc == "clone" && !errors.Is(e, gateway.ErrDenied) || (tc == "invalid" || tc == "overflow") && !errors.Is(e, errState) {
					t.Fatal(e)
				}
				if (tc == "unknown" || tc == "same attempt") && !errors.Is(e, receive.ErrUnknown) {
					t.Fatal(e)
				}
			}
		})
	}
}

func TestSmartReadyRepository(t *testing.T) {
	for _, tc := range []string{"clone", "push discovery", "upload", "push", "missing", "pending", "stale", "disabled", "second slot", "intent on read", "missing intent", "policy denial", "wrong name", "damaged"} {
		t.Run(tc, func(t *testing.T) {
			d, f, r, _ := creationSetup(t)
			row := f.owner
			row.repo = reservation{id: 10, op: "create:original", ready: true}
			slot := pb.RepoSlot_REPO_SLOT_PRIMARY
			intent := &pb.FrozenPushIntent{Refs: []*pb.ExpectedRefIntent{{RefName: "refs/heads/main"}}}
			switch tc {
			case "clone":
				r.HttpRequest.RawQuery = "service=git-upload-pack"
			case "push", "upload", "missing intent":
				r.HttpRequest = &pb.HttpRequestMeta{Path: "/gs1/demo.git/git-receive-pack", Method: "POST", HasBody: true, ContentLength: -1}
				if tc == "upload" {
					r.HttpRequest.Path = "/gs1/demo.git/git-upload-pack"
				}
				if tc == "push" {
					r.PushIntent = intent
				}
			case "wrong name":
				r.HttpRequest.Path = "/gs1/other.git/info/refs"
			case "policy denial":
				f.fail = "session-denied"
			case "intent on read":
				r.PushIntent = intent
			case "missing":
				row.repo = reservation{}
			case "pending":
				row.repo.ready = false
			case "damaged":
				row.repo.id = -1
			case "stale":
				row.epoch++
			case "disabled":
				row.enabled = false
			case "second slot":
				slot = pb.RepoSlot_REPO_SLOT_SECONDARY_SRC
			}
			before := *row
			q, e := d.a.ResolveRepository(t.Context(), r, 7, slot)
			if before != *row {
				t.Fatal("changed reservation")
			}
			switch tc {
			case "clone", "push discovery", "upload", "push":
				if e != nil || q.RepoId != "10" || q.Space != "gs1" || q.RepoName != "demo" || q.CreateIfMissing || q.Slot != slot {
					t.Fatal(q, e)
				}
				want := pb.AccessMode_ACCESS_MODE_READ_ONLY
				if tc == "push" {
					want = pb.AccessMode_ACCESS_MODE_READ_WRITE
				}
				if q.Mode != want {
					t.Fatal(q)
				}
			case "damaged":
				if !errors.Is(e, errState) {
					t.Fatal(e)
				}
			default:
				if q != nil || !errors.Is(e, gateway.ErrDenied) {
					t.Fatal(q, e)
				}
			}
		})
	}
}

func TestRegisterBusinessRepository(t *testing.T) {
	for _, tc := range []string{"new", "existing", "conflict", "missing user", "invalid login", "wrong space"} {
		t.Run(tc, func(t *testing.T) {
			d, f, start, b := creationSetup(t)
			if f.owner.login != "owner-gs1" {
				t.Fatal(f.owner.login)
			}
			f.owner.repo = reservation{id: 10, op: b.expected}
			b.outcome = pb.OperationOutcome_OPERATION_OUTCOME_COMMITTED
			switch tc {
			case "existing":
				f.owner.fullName = "owner-gs1/demo"
			case "wrong space":
				f.owner.login = "owner-gs2"
			case "conflict":
				f.owner.fullName = "other/demo"
			case "missing user":
				f.owner.login = ""
			case "invalid login":
				f.owner.login = "a/b"
			}
			before := *f.owner
			req, err := d.ResolveRepository(t.Context(), start, 7, 1)
			if tc == "new" || tc == "existing" {
				if err != nil || req == nil || !f.owner.repo.ready || f.owner.fullName != "owner-gs1/demo" {
					t.Fatal(req, err, f.owner)
				}
			} else if err == nil || req != nil || *f.owner != before {
				t.Fatal(req, err, f.owner)
			}
		})
	}
}
