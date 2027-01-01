package metadb

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
)

type ownerRows struct {
	pr                                  pull
	result                              string
	businessBranch                      string
	pin                                 int64
	ownerMapping                        int64
	ownerName                           string
	delayedMapping                      bool
	sequenceLocks                       int
	subjectType, subjectID              string
	login, fullName                     string
	repoNext                            int64
	repo                                reservation
	epoch, next, user, owner, genOffset int64
	enabled                             bool
	session                             string
}

func (f *fake) ownerQuery(q string, a []driver.NamedValue) (driver.Rows, error) {
	d := &f.ownerTx
	switch q {
	case lockPullNumber:
		if f.fail == "overflow pull" {
			return &row{data: []driver.Value{int64(1<<63 - 1)}}, nil
		}
		return &row{data: []driver.Value{int64(1)}}, nil
	case pullByNumber, pullByState, pullList, pullByPair:
		p := d.pr
		r := &row{done: p.Number == 0 || q == pullByPair && p.State != "open", data: []driver.Value{p.Number, p.State, p.Merged, p.Title, p.Body, p.Head.Ref, p.Base.Ref, p.Head.SHA, p.Base.SHA, p.MergeSHA, p.pending, p.merge, p.head, p.base}}
		if f.fail == "collision" && q == pullByPair {
			return &collisionRows{r, 8}, nil
		}
		return r, nil
	case lockChange:
		return &row{done: true}, nil
	case lockProtection:
		return &row{data: []driver.Value{int64(10)}, done: f.fail == "missing protection"}, nil
	case lockDue:
		return &row{data: []driver.Value{d.result != "", int64(1)}}, nil
	case lockPolicyJob:
		return &row{data: []driver.Value{d.result, int64(0), int64(3)}}, nil
	case firstDue:
		return &row{data: []driver.Value{int64(2)}, done: d.result != "pending"}, nil
	case listRepos, scopedRepo:
		if a[2].Value != int64(9) || q == scopedRepo && a[3].Value != "demo" {
			f.t.Fatal("unexpected repository scope")
		}
		return &row{data: []driver.Value{int64(10), "demo", "owner-gs1/demo", "main", false, f.fail == "disabled"}, done: f.fail == "empty" || q == listRepos && a[4].Value.(string) >= "demo"}, nil
	case userQuery, repoQuery, orgQuery, collabQuery, membersQuery, teamQuery, grantQuery, rulesQuery, branchQuery, statusQuery, runQuery:
		return f.policyRows(q, a)
	case lockUser:
		if d.ownerMapping != 0 && a[2].Value == d.ownerMapping {
			return &row{data: []driver.Value{"User", d.ownerName}}, nil
		}
		return &row{data: []driver.Value{"User", d.login}, done: d.login == "" || a[2].Value != d.user}, nil
	case lockBusinessRepo:
		return &row{data: []driver.Value{d.owner, "demo", d.fullName, "refs/heads/main", false, false}, done: d.fullName == ""}, nil
	case gate, lockGate:
		if q == lockGate {
			f.locks++
		}
		return &row{data: []driver.Value{d.epoch, f.fail == "deleted merge", int64(3)}}, nil
	case ownerSpace, lockOwner:
		if a[2].Value != "gs1" {
			f.t.Fatal("space")
		}
		return &row{data: []driver.Value{d.owner, d.enabled, 3 + d.genOffset}, done: d.owner == 0}, nil
	case mapping:
		if d.subjectType != "" && d.subjectType != "workspace_owner" && a[2].Value == "workspace_owner" && a[3].Value == "drive9_owner:ws:gs1" {
			return &row{data: []driver.Value{d.ownerMapping}, done: d.ownerMapping == 0}, nil
		}
		// Replay the initial miss seen by the other shard before the winner committed.
		if d.delayedMapping {
			d.delayedMapping = false
			return &row{done: true}, nil
		}
		kind, id := d.subjectType, d.subjectID
		if kind == "" {
			kind, id = "workspace_owner", "drive9_owner:ws:gs1"
		}
		if a[2].Value != kind || a[3].Value != id {
			f.t.Fatal("subject")
		}
		return &row{data: []driver.Value{d.user}, done: d.user == 0}, nil
	case pinned:
		return &row{data: []driver.Value{d.pin}, done: d.session != a[2].Value}, nil
	case lookupRepo:
		branch := d.repo.branch
		if branch == "" {
			branch = "main"
		}
		if a[2].Value != "gs1" || a[3].Value != "demo" {
			f.t.Fatal("route")
		}
		return &row{data: []driver.Value{d.repo.id, d.repo.op, d.repo.ready, int64(3), branch}, done: d.repo.id == 0}, nil
	case lockSequence:
		if a[2].Value == "repo" && f.locks == 1 {
			if f.fail == "peerRepo" {
				d.repo = reservation{id: 11, op: "create:peer"}
				d.repoNext = 12
			}
			return &row{data: []driver.Value{d.repoNext}}, nil
		}
		if f.locks != 1 || a[2].Value != "user" {
			f.t.Fatal("sequence order")
		}
		d.sequenceLocks++
		return &row{data: []driver.Value{d.next}, done: d.next == 0}, nil
	}
	panic(q)
}
func (f *fake) ownerExec(q string, a []driver.NamedValue) (driver.Result, error) {
	d := &f.ownerTx
	if f.fail == q {
		return nil, io.EOF
	}
	switch q {
	case advancePullNumber:
		return driver.RowsAffected(1), nil
	case insertPull:
		d.pr = pull{Number: a[3].Value.(int64), State: "open", Title: a[7].Value.(string), Head: pullRef{a[9].Value.(string), a[11].Value.(string)}, Base: pullRef{a[10].Value.(string), a[12].Value.(string)}}
		return driver.RowsAffected(1), nil
	case stageMerge:
		if f.fail == "late epoch" {
			d.epoch++
		}
		d.pr.pending, d.pr.merge, d.pr.head, d.pr.base = a[0].Value.(string), a[1].Value.(string), a[2].Value.(string), a[3].Value.(string)
		return driver.RowsAffected(1), nil
	case resolveMerge:
		if f.fail == "cleanup failure" {
			return nil, io.EOF
		}
		if d.pr.State != a[15].Value || d.pr.pending != a[16].Value || d.pr.merge != a[17].Value || d.pr.head != a[18].Value || d.pr.base != a[19].Value {
			return driver.RowsAffected(0), nil
		}
		d.pr.State, d.pr.Merged, d.pr.Head.SHA, d.pr.Base.SHA, d.pr.MergeSHA = a[0].Value.(string), a[1].Value.(bool), a[2].Value.(string), a[3].Value.(string), a[4].Value.(string)
		d.pr.pending, d.pr.merge, d.pr.head, d.pr.base = "", "", "", ""
		return driver.RowsAffected(1), nil
	case setDue:
		return driver.RowsAffected(1), nil
	case updatePolicyJob:
		d.result = a[0].Value.(string)
		return driver.RowsAffected(1), nil
	}
	if f.locks == 16 {
		switch q {
		case advance:
			d.epoch = a[0].Value.(int64)
		case putPending:
			d.result = "pending"
		case advanceSession, replaceProtection, deleteProtection, record:
		default:
			f.t.Fatal(q)
		}
		return driver.RowsAffected(1), nil
	}
	if f.locks != 1 {
		f.t.Fatal("write without gate")
	}
	expected := d.owner
	if d.subjectType == "scoped_api_key" || d.subjectType == "credential_lineage" {
		expected = d.next - 1
	}
	switch q {
	case insertUser:
		if d.subjectType != "" && a[2].Value == d.owner {
			d.ownerName = a[4].Value.(string)
			break
		}
		if f.fail == "key user" {
			return nil, io.EOF
		}
		if d.login != "" || a[2].Value != expected || a[3].Value != "User" {
			return nil, errState
		}
		d.login = a[4].Value.(string)
	case insertBusinessRepo:
		if a[2].Value != d.repo.id || a[3].Value != d.owner || a[4].Value != "demo" || a[6].Value != "refs/heads/"+d.repo.branch && !(d.repo.branch == "" && a[6].Value == "refs/heads/main") || a[7].Value != false || a[8].Value != false {
			return nil, errState
		}
		d.fullName = a[5].Value.(string)
		d.businessBranch = a[6].Value.(string)
	case insertRepo:
		if d.repo.id != 0 || a[2].Value != "gs1" || a[3].Value != "demo" || a[4].Value != int64(3) || a[7].Value != false {
			f.t.Fatal("insert repo")
		}
		d.repo = reservation{id: a[5].Value.(int64), op: a[6].Value.(string), branch: a[8].Value.(string)}
	case finishRepo, retryRepo:
		var branch string
		if q == retryRepo {
			branch = a[1].Value.(string)
			a = append([]driver.NamedValue{a[0]}, a[2:]...)
		}
		if a[3].Value != "gs1" || a[4].Value != "demo" || a[5].Value != int64(3) || a[6].Value != d.repo.id || a[7].Value != d.repo.op || a[8].Value != d.repo.ready {
			return driver.RowsAffected(0), nil
		}
		if q == finishRepo {
			d.repo.ready = a[0].Value.(bool)
		} else {
			d.repo.op = a[0].Value.(string)
			d.repo.branch = branch
		}
	case incrementSequence:
		if f.fail == "key sequence" && d.owner != 0 {
			return nil, io.EOF
		}
		if a[3].Value == "repo" && a[4].Value == d.repoNext && a[0].Value == d.repoNext+1 {
			d.repoNext++
			break
		}
		if a[3].Value != "user" || a[4].Value != d.next || a[0].Value != d.next+1 {
			f.t.Fatal("sequence")
		}
		d.next++
	case insertOwner:
		if d.owner != 0 || a[2].Value != "gs1" || a[3].Value != int64(3) {
			f.t.Fatal("space reservation")
		}
		d.owner = a[4].Value.(int64)
		d.enabled = a[5].Value.(bool)
	case claim:
		if a[8].Value == "workspace_owner" && a[9].Value != "drive9_owner:ws:gs1" {
			f.t.Fatal("unscoped claim")
		}
		if d.user != 0 && d.subjectType != "" {
			expected = d.user
		}
		if d.session == a[2].Value {
			return nil, &mysql.MySQLError{Number: 1062}
		}
		if f.fail == "unmapped list" {
			expected = 0
		}
		if a[6].Value != expected {
			f.t.Fatal("session")
		}
		d.session = a[2].Value.(string)
		d.pin = expected
	case insertSubject:
		if d.subjectType != "" && a[2].Value == "workspace_owner" {
			if f.fail == "owner subject" {
				return nil, io.EOF
			}
			if a[3].Value != "drive9_owner:ws:gs1" || a[4].Value != d.owner {
				return nil, errState
			}
			d.ownerMapping = d.owner
			break
		}
		if f.fail == "key subject" {
			return nil, io.EOF
		}
		if d.user != 0 || a[4].Value != expected {
			f.t.Fatal("subject reservation")
		}
		d.user = a[4].Value.(int64)
	default:
		panic(q)
	}
	return driver.RowsAffected(1), nil
}

type enrollmentPolicy struct {
	*fake
	calls int
	peer  *ownerRows
}

func (p *enrollmentPolicy) AuthorizeEnrollment(_ context.Context, s *pb.SessionStart, r gateway.SmartRequest, epoch uint64) error {
	p.calls++
	if p.peer != nil {
		*p.owner = *p.peer
	}
	if p.commits != 1 || epoch != 7 || r.Repo != "demo" || r.Space != "gs1" || !r.Discovery || !r.Receive {
		p.t.Fatal("wrong preflight")
	}
	switch p.fail {
	case "deny":
		return gateway.ErrDenied
	case "outage":
		return io.EOF
	case "revoke":
		p.owner.epoch++
	case "peer":
		p.owner.next = 10
		p.owner.owner = 9
		p.owner.user = 9
		p.owner.login = "owner-gs1"
		p.owner.enabled = true
	}
	return nil
}

func ownerStart() *pb.SessionStart {
	return &pb.SessionStart{SessionId: strings.Repeat("a", 64), OpId: "op", Scope: &pb.WorkspaceScope{TenantId: "t", FsId: "ws", FsGeneration: 3, DataAuthEpoch: 1}, Principal: &pb.VerifiedPrincipal{Space: "gs1", SubjectType: "workspace_owner", SubjectId: "drive9_owner:ws", ScopedRepoName: "demo", AllowedActions: []string{"read", "write", "create"}}, Limits: &pb.SessionLimits{DeadlineUnixMs: time.Now().Add(time.Minute).UnixMilli()}, HttpRequest: &pb.HttpRequestMeta{Method: "GET", Path: "/gs1/demo.git/info/refs", RawQuery: "service=git-receive-pack"}}
}

func TestOwnerEnrollment(t *testing.T) {
	for _, name := range []string{"ticket", "root", "peer", "existing user"} {
		t.Run(name, func(t *testing.T) {
			s, f := fixture(t, name)
			d := &ownerRows{epoch: 7, next: 9}
			f.owner = d
			p := &enrollmentPolicy{fake: f}
			a, _ := s.WithPolicy(p)
			r := ownerStart()
			if name == "root" {
				r.Principal.ScopedRepoName = ""
			}
			if name == "existing user" {
				d.next = 10
				d.user = 9
				d.login = "owner-gs1"
			}
			if epoch, e := a.Admit(t.Context(), r); e != nil || epoch != 7 || d.owner != 9 || d.user != 9 || !d.enabled || d.next != 10 {
				t.Fatal(epoch, e, d)
			}
			if e := a.Check(t.Context(), r, 7); e != nil {
				t.Fatal(e)
			}
			r.SessionId = strings.Repeat("b", 64)
			if _, e := a.Admit(t.Context(), r); e != nil || p.calls != 1 || d.next != 10 {
				t.Fatal(e, d)
			}
			d.enabled = false
			if e := a.Check(t.Context(), r, 7); !errors.Is(e, gateway.ErrDenied) {
				t.Fatal(e)
			}
			if _, e := a.Admit(t.Context(), r); !errors.Is(e, gateway.ErrDenied) || p.calls != 1 {
				t.Fatal(e)
			}
		})
	}
}
func TestCleanupFailureDoesNotUndoAdmission(t *testing.T) {
	s, f := fixture(t, expireSessions)
	f.owner = &ownerRows{epoch: 7, next: 9}
	a, _ := s.WithPolicy(&enrollmentPolicy{fake: f})
	r := ownerStart()
	if epoch, err := a.Admit(t.Context(), r); err != nil || epoch != 7 || f.rollbacks != 1 || f.owner.session != r.SessionId {
		t.Fatal(epoch, err, f.rollbacks, f.owner.session)
	}
	if err := a.Check(t.Context(), r, 7); err != nil {
		t.Fatal(err)
	}
}

func TestOwnerEnrollmentRefusals(t *testing.T) {
	for _, name := range []string{"deny", "outage", "revoke", "missing", "overflow", "clone", "mismatch", "disabled", "replay", "no policy", incrementSequence, insertOwner, insertUser, claim, insertSubject} {
		t.Run(name, func(t *testing.T) {
			s, f := fixture(t, name)
			d := &ownerRows{epoch: 7, next: 9}
			f.owner = d
			p := &enrollmentPolicy{fake: f}
			a, _ := s.WithPolicy(p)
			r := ownerStart()
			switch name {
			case "missing":
				d.next = 0
			case "overflow":
				d.next = math.MaxInt64
			case "clone":
				r.HttpRequest.RawQuery = "service=git-upload-pack"
			case "mismatch":
				r.Principal.ScopedRepoName = "other"
			case "disabled":
				d.owner = 9
			case "replay":
				d.session = r.SessionId
			case "no policy":
				a, _ = s.WithPolicy(f)
			}
			before := *d
			if name == "revoke" {
				before.epoch++
			}
			denied := false
			switch name {
			case "deny", "revoke", "clone", "mismatch", "disabled", "replay", "no policy":
				denied = true
			}
			if epoch, e := a.Admit(t.Context(), r); e == nil || errors.Is(e, gateway.ErrDenied) != denied || epoch != 0 || *d != before || f.checks != 0 {
				t.Fatal(epoch, e, d)
			}
		})
	}
}

func TestOwnerBindingIntegrity(t *testing.T) {
	for _, phase := range []string{"existing", "peer", "check"} {
		for _, defect := range []string{"orphan", "invalid owner", "invalid user", "generation", "drift", "counter", "disabled"} {
			if defect == "counter" && phase != "peer" {
				continue
			} // Only allocation reads the sequence.
			t.Run(phase+"/"+defect, func(t *testing.T) {
				s, f := fixture(t, "")
				f.owner = &ownerRows{epoch: 7, next: 9}
				p := &enrollmentPolicy{fake: f}
				a, _ := s.WithPolicy(p)
				r := ownerStart()
				row := ownerRows{epoch: 7, next: 10, user: 9, owner: 9, enabled: true}
				want := errState
				switch defect {
				case "orphan":
					row.user = 0
				case "invalid owner":
					row.owner = -1
				case "invalid user":
					row.user = -1
				case "generation":
					row.genOffset = 1
				case "drift":
					row.owner = 8
				case "counter":
					row.next = 9
				case "disabled":
					row.enabled = false
					want = gateway.ErrDenied
				}
				if phase == "check" {
					if _, err := a.Admit(t.Context(), r); err != nil {
						t.Fatal(err)
					}
					row.session = r.SessionId
					row.pin = 9
				}
				if phase == "peer" {
					p.peer = &row
				} else {
					*f.owner = row
				}
				var err error
				if phase == "check" {
					err = a.Check(t.Context(), r, 7)
				} else {
					_, err = a.Admit(t.Context(), r)
				}
				if !errors.Is(err, want) || *f.owner != row {
					t.Fatal(err, want, *f.owner)
				}
			})
		}
	}
}

func TestKeyAdmission(t *testing.T) {
	for _, tc := range []struct{ kind, id, login string }{
		{"scoped_api_key", "drive9_apikey:k", "key-535628c7a28149dc"},
		{"credential_lineage", "iam:actor", "key-d46007b038937f43"},
	} {
		for _, fail := range []string{"", incrementSequence, insertUser, claim, insertSubject} {
			t.Run(tc.kind+"/"+fail, func(t *testing.T) {
				store, f := fixture(t, "")
				f.owner = &ownerRows{epoch: 7, next: 9, owner: 8, enabled: true, repo: reservation{id: 10, op: "create:old", ready: true}, subjectType: tc.kind, subjectID: tc.id}
				f.fail = fail
				if fail == "" {
					f.fail = "personal"
				}
				a, err := store.SmartAuthority()
				if err != nil {
					t.Fatal(err)
				}
				s := ownerStart()
				s.Principal.SubjectType, s.Principal.SubjectId = tc.kind, tc.id
				if tc.kind == "scoped_api_key" {
					s.Principal.ApiKeyId = "k"
				}
				if err = a.Check(t.Context(), s, 7); !errors.Is(err, gateway.ErrDenied) || f.owner.next != 9 {
					t.Fatal(err, f.owner)
				}
				epoch, err := a.Admit(t.Context(), s)
				if fail != "" {
					if err == nil || f.owner.user != 0 || f.owner.next != 9 || f.owner.login != "" || f.owner.session != "" {
						t.Fatal(err, f.owner)
					}
					return
				}
				if err != nil || epoch != 7 {
					t.Fatal(err, epoch)
				}
				if err = a.Check(t.Context(), s, epoch); err != nil {
					t.Fatal(err)
				}
				f.owner.delayedMapping = true
				firstShard := shardFor(s.OpId)
				for shardFor(s.OpId) == firstShard {
					s.OpId += "b"
				}
				s.SessionId = strings.Repeat("b", 64)
				if _, err = a.Admit(t.Context(), s); err != nil || f.owner.user != 9 || f.owner.next != 10 || f.owner.login != tc.login || f.owner.owner != 8 || f.owner.sequenceLocks != 2 || f.owner.delayedMapping {
					t.Fatal(err, f.owner)
				}
			})
		}
	}
}

func TestFirstKeyCreation(t *testing.T) {
	for _, kind := range []string{"scoped_api_key", "credential_lineage"} {
		for _, tc := range []string{"new", "existing", "alias", "key sequence", "key user", claim, "key subject", "owner subject"} {
			t.Run(kind+"/"+tc, func(t *testing.T) {
				store, f := fixture(t, "")
				s := ownerStart()
				p := s.Principal
				p.SubjectType, p.SubjectId = kind, "iam:actor"
				if kind == "scoped_api_key" {
					p.ApiKeyId = "k"
					p.SubjectId = "drive9_apikey:k"
				}
				r, err := gateway.OwnerDiscovery(s)
				if err != nil {
					t.Fatal(err)
				}
				p.AllowedActions = []string{"read", "write"}
				if _, err := gateway.OwnerDiscovery(s); !errors.Is(err, gateway.ErrDenied) {
					t.Fatal(err)
				}
				p.AllowedActions = append(p.AllowedActions, "create")
				f.owner = &ownerRows{epoch: 7, next: 9, repoNext: 11, subjectType: kind, subjectID: p.SubjectId}
				if tc == "existing" {
					f.owner.user = 8
					f.owner.login = "existing"
				}
				if tc == "alias" {
					f.owner.user = 9
				}
				before := *f.owner
				f.fail = tc
				a, err := store.SmartAuthority()
				if err != nil {
					t.Fatal(err)
				}
				epoch, err := a.Admit(t.Context(), s)
				if tc != "new" && tc != "existing" {
					want := error(io.EOF)
					if tc == "alias" {
						want = errState
					}
					if !errors.Is(err, want) || before != *f.owner {
						t.Fatal(err, f.owner)
					}
					return
				}
				if err != nil || epoch != 7 {
					t.Fatal(err, epoch)
				}
				d := f.owner
				if d.owner != 9 || d.ownerMapping != 9 || d.ownerName != "owner-gs1" || d.session != s.SessionId {
					t.Fatal(d)
				}
				if tc == "new" && (d.user != 10 || d.next != 11 || !strings.HasPrefix(d.login, "key-")) || tc == "existing" && (d.user != 8 || d.next != 10 || d.login != "existing") {
					t.Fatal(d)
				}
				attempt := discovery{a: a, start: s, route: r, k: scope{"t", "ws"}, epoch: epoch}
				if err = attempt.reserve(t.Context()); err != nil {
					t.Fatal(err)
				}
				if err = attempt.transition(t.Context(), true); err != nil || d.fullName != "owner-gs1/demo" || !d.repo.ready {
					t.Fatal(err, d)
				}
			})
		}
	}
}

func TestLocalOwnerSubjectBySpace(t *testing.T) {
	s := ownerStart()
	for _, space := range []string{"gs2", "gs3"} {
		s.Principal.Space = space
		sub, e := localSubject(s)
		if e != nil || sub.ID != "drive9_owner:ws:"+space || s.Principal.SubjectId != "drive9_owner:ws" {
			t.Fatal(sub, e)
		}
	}
	s.Principal.SubjectId += ":gs3"
	if _, e := localSubject(s); e == nil {
		t.Fatal("unexpected local id on wire")
	}
}

func TestRESTCreateEnrollment(t *testing.T) {
	for _, kind := range []string{"workspace_owner", "scoped_api_key", "credential_lineage"} {
		t.Run(kind, func(t *testing.T) {
			s, f := fixture(t, "")
			d := &ownerRows{epoch: 7, next: 9, repoNext: 11}
			f.owner = d
			a, err := s.SmartAuthority()
			if err != nil {
				t.Fatal(err)
			}
			st := ownerStart()
			st.HttpRequest = &pb.HttpRequestMeta{Method: "POST", Path: "/api/v3/user/repos", HasBody: true}
			p := st.Principal
			if kind != "workspace_owner" {
				p.SubjectType, p.SubjectId = kind, "iam:actor"
				if kind == "scoped_api_key" {
					p.ApiKeyId, p.SubjectId = "k", "drive9_apikey:k"
				}
				d.subjectType, d.subjectID = kind, p.SubjectId
			}
			before := *d
			p.WorkspaceReadOnly = true
			if _, err = a.Admit(t.Context(), st); !errors.Is(err, gateway.ErrDenied) || *d != before {
				t.Fatal(err, d)
			}
			p.WorkspaceReadOnly = false
			epoch, err := a.Admit(t.Context(), st)
			if err != nil || epoch != 7 || d.owner != 9 || !d.enabled || d.pin != d.user || d.user <= 0 || (d.user == d.owner) != (kind == "workspace_owner") {
				t.Fatal(epoch, err, d)
			}
			if err = a.Check(t.Context(), st, epoch); err != nil || d.repoNext != 11 || d.repo.id != 0 || d.fullName != "" {
				t.Fatal(err, d)
			}
			d.enabled = false
			if err = a.Check(t.Context(), st, epoch); !errors.Is(err, gateway.ErrDenied) {
				t.Fatal(err)
			}
		})
	}
}
