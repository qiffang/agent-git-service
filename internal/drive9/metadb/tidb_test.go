//go:build drive9_tidb

package metadb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
)

// Use an isolated database provisioned from schema.sql. Each run uses a
// new fixture prefix. Never rewrite existing workspaces or delete test rows.
func TestTiDBAdmission(t *testing.T) {
	dsn := os.Getenv("DRIVE9_AGS_ISOLATED_TEST_DSN")
	if dsn == "" {
		t.Skip("isolated TiDB fixture required")
	}
	setup, e := sql.Open("mysql", dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer setup.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	k := scope{"fixture-" + uuid.NewString(), "ws"}
	sub := "test:subject"
	seed, e := Open(dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer seed.Close()
	initReq := &pb.InitializeWorkspaceRequest{TenantId: k.tenant, FsId: k.fs, FsGeneration: 1, InitGeneration: 1, ChangeId: "init:1:1"}
	if out, err := seed.Initialize(ctx, initReq); err != nil || out.GetMetaAuthEpoch() != 1 || out.GetFsDeleted() {
		t.Fatal(out, err)
	}
	if _, e = setup.ExecContext(ctx, "INSERT INTO ags_subjects (tenant_id,fs_id,subject_type,subject_id,user_id,fs_generation) VALUES (?,?,?,?,1,1)", k.tenant, k.fs, "credential_lineage", sub); e != nil {
		t.Fatal(e)
	}
	id := strings.ReplaceAll(uuid.NewString()+uuid.NewString(), "-", "")
	expiry := time.Now().Add(time.Minute).UnixMilli()
	for _, fs := range []string{k.fs, "empty"} {
		for _, p := range []struct {
			q    string
			args []any
		}{
			{scopedRepo, []any{k.tenant, fs, 1, "demo"}},
			{lookupRepo, []any{k.tenant, fs, "gs1", "demo"}},
			{finishRepo, []any{true, k.tenant, fs, "gs1", "demo", 1, 11, "create:op", false}},
			{retryRepo, []any{"create:retry", "develop", k.tenant, fs, "gs1", "demo", 1, 11, "create:op", false}},
			{userQuery, []any{k.tenant, fs, 1}},
			{repoQuery, []any{k.tenant, fs, 1}},
			{collabQuery, []any{k.tenant, fs, 1, 2}},
			{orgQuery, []any{k.tenant, fs, 1, 2}},
			{membersQuery, []any{k.tenant, fs, 1}},
			{teamQuery, []any{k.tenant, fs, 1}},
			{grantQuery, []any{k.tenant, fs, 1, 2}},
			{branchQuery, []any{k.tenant, fs, 1, "main"}},
			{rulesQuery, []any{k.tenant, fs, 1}},
			{statusQuery, []any{k.tenant, fs, 1, strings.Repeat("1", 40), "test"}},
			{runQuery, []any{k.tenant, fs, 1, strings.Repeat("1", 40), "test"}},
			{lockUser, []any{k.tenant, fs, 1}}, {lockBusinessRepo, []any{k.tenant, fs, 1}},
			{ownerSpace, []any{k.tenant, fs, "gs1"}}, {lockOwner, []any{k.tenant, fs, "gs1"}}, {incrementSequence, []any{2, k.tenant, fs, "user", 1}},
			{lockMarker, []any{k.tenant, fs}}, {lockSequence, []any{k.tenant, fs, "user"}}, {lockWake, []any{k.tenant, fs, bucketFor(scope{k.tenant, fs})}},
			{moveMarker, []any{2, k.tenant, fs, 1}}, {tombReceipt, []any{k.tenant, fs, "tombstone:test"}},
			{gate, []any{k.tenant, fs, 0}}, {lockGate, []any{k.tenant, fs, 0}}, {advance, []any{2, false, k.tenant, fs, 0}},
			{mapping, []any{k.tenant, fs, "credential_lineage", sub, 1}},
			{pinned, []any{k.tenant, fs, id, 1, "op", 1, "credential_lineage", sub, expiry, make([]byte, 32)}},
			{change, []any{k.tenant, fs, "change"}},
		} {
			checkAccessPlan(t, ctx, setup, p.q, p.args...)
		}
	}
	req := &pb.SessionStart{OpId: "op", SessionId: id, Scope: &pb.WorkspaceScope{TenantId: k.tenant, FsId: k.fs, FsGeneration: 1, DataAuthEpoch: 1}, Principal: &pb.VerifiedPrincipal{SubjectType: "credential_lineage", SubjectId: sub, Space: "space"}, Limits: &pb.SessionLimits{DeadlineUnixMs: expiry}}
	var replicas []*Authority
	for range 2 {
		s, e := Open(dsn)
		if e != nil {
			t.Fatal(e)
		}
		defer s.Close()
		a, e := s.WithPolicy(testMembership{})
		if e != nil {
			t.Fatal(e)
		}
		replicas = append(replicas, a)
	}
	// Only the successful admission should attempt a cleanup batch.
	for i := 0; i < 34; i++ {
		fs := k.fs
		if i == 33 {
			fs = "other"
		}
		if _, err := setup.ExecContext(ctx, claim, k.tenant, fs, fmt.Sprintf("%064d", i), 1, "old", i+1, 1, 1, "credential_lineage", sub, make([]byte, 32)); err != nil {
			t.Fatal(err)
		}
	}
	var wins atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, a := range replicas {
		wg.Go(func() {
			<-start
			epoch, err := a.Admit(ctx, req)
			if err == nil && epoch == 1 {
				wins.Add(1)
			} else if !errors.Is(err, gateway.ErrDenied) {
				t.Error(epoch, err)
			}
		})
	}
	close(start)
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatal("single-use admission", wins.Load())
	}
	for fs, want := range map[string]int{k.fs: 33, "other": 34} {
		var count, last int
		if err := setup.QueryRowContext(ctx, "SELECT COUNT(*),MAX(expires_ms) FROM ags_sessions WHERE tenant_id=? AND fs_id=? AND expires_ms<?", k.tenant, fs, expiry).Scan(&count, &last); err != nil || count != 1 || last != want {
			t.Fatal(fs, count, last, err)
		}
	}
	if e := replicas[1].Check(ctx, req, 1); e != nil {
		t.Fatal(e)
	}
	// Hold the remaining expired row throughout a second admission. Only
	// its cleanup may time out; the session must already be usable.
	lock, err := setup.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	var expires int64
	if err = lock.QueryRowContext(ctx, "SELECT expires_ms FROM ags_sessions WHERE tenant_id=? AND fs_id=? AND session_id=? FOR UPDATE", k.tenant, k.fs, fmt.Sprintf("%064d", 32)).Scan(&expires); err != nil || expires != 33 {
		t.Fatal(expires, err)
	}
	short, cancelShort := context.WithTimeout(ctx, 3*time.Second)
	defer cancelShort()
	req.SessionId = strings.Repeat("b", 64)
	req.OpId = "contended"
	if epoch, err := replicas[0].Admit(short, req); err != nil || epoch != 1 {
		t.Fatal(epoch, err)
	}
	if err := replicas[1].Check(short, req, 1); err != nil {
		t.Fatal(err)
	}
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	req.SessionId, req.OpId = id, "op"
	bump := &pb.CoordinateAuthEpochRequest{TenantId: k.tenant, FsId: k.fs, FsGeneration: 1, ChangeId: "change", BumpMetaEpoch: true}
	for _, a := range replicas {
		wg.Go(func() {
			out, e := a.Bump(ctx, bump)
			if e != nil || out.GetMetaAuthEpoch() != 2 {
				t.Error(out, e)
			}
		})
	}
	wg.Wait()
	if out, err := seed.Initialize(ctx, initReq); err != nil || out.GetMetaAuthEpoch() != 2 || out.GetFsDeleted() {
		t.Fatal(out, err)
	}
	if e := replicas[0].Check(ctx, req, 1); !errors.Is(e, gateway.ErrDenied) {
		t.Fatal("old epoch", e)
	}
	tomb := &pb.InitializeWorkspaceRequest{TenantId: k.tenant, FsId: k.fs, FsGeneration: 1, InitGeneration: 1, TombstoneOnly: true, ChangeId: "tombstone:delete"}
	for i, a := range replicas {
		wg.Go(func() {
			r := initReq
			if i == 1 {
				r = tomb
			}
			out, e := a.Initialize(ctx, r)
			if e != nil || !(out.GetMetaAuthEpoch() == 3 && out.GetFsDeleted() || i == 0 && out.GetMetaAuthEpoch() == 2 && !out.GetFsDeleted()) {
				t.Error(i, out, e)
			}
		})
	}
	wg.Wait()
	for _, r := range []*pb.InitializeWorkspaceRequest{initReq, tomb} {
		if out, e := seed.Initialize(ctx, r); e != nil || out.GetMetaAuthEpoch() != 3 || !out.GetFsDeleted() {
			t.Fatal(out, e)
		}
	}
}

type testMembership struct{}

func (testMembership) Authorize(_ context.Context, _ *pb.SessionStart, user int64, epoch uint64) error {
	if user != 1 || epoch != 1 {
		return gateway.ErrDenied
	}
	return nil
}

func checkAccessPlan(t *testing.T, ctx context.Context, db *sql.DB, q string, args ...any) {
	t.Helper()
	checkPlan(t, ctx, db, "EXPLAIN ", q, -1, args...)
}
func checkPlan(t *testing.T, ctx context.Context, db *sql.DB, mode, q string, wantRows int, args ...any) {
	t.Helper()
	rows, e := db.QueryContext(ctx, mode+q, args...)
	if e != nil {
		t.Fatal(e)
	}
	defer rows.Close()
	cols, e := rows.Columns()
	if e != nil {
		t.Fatal(e)
	}
	if wantRows >= 0 {
		found := false
		for _, name := range cols {
			found = found || strings.EqualFold(name, "actRows")
		}
		if !found {
			t.Fatal("missing actRows in EXPLAIN ANALYZE")
		}
	}
	var plan []planStep
	var actual []actualStep
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		dest := make([]any, len(cols))
		for i := range vals {
			dest[i] = &vals[i]
		}
		if err := rows.Scan(dest...); err != nil {
			t.Fatal(err)
		}
		step := planStep{op: vals[0].String}
		measured := actualStep{op: step.op}
		for i, name := range cols {
			if strings.EqualFold(name, "access object") {
				step.object = vals[i].String
			}
			if strings.EqualFold(name, "actRows") && wantRows >= 0 {
				n, err := strconv.Atoi(vals[i].String)
				if err != nil {
					t.Fatal(err)
				}
				measured.rows = n
			}
			if strings.EqualFold(name, "task") {
				measured.task = vals[i].String
			}
			if strings.EqualFold(name, "operator info") {
				step.info = vals[i].String
			}
		}
		if wantRows >= 0 {
			actual = append(actual, measured)
		}
		plan = append(plan, step)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	t.Log(q, plan, actual)
	if q == pullList || q == pullByState || q == pullByPair {
		if !validPullPlan(q, args, plan, actual, wantRows) {
			t.Fatalf("unexpected pull plan: %+v %+v", plan, actual)
		}
		return
	}
	if q == dueWakeSameTenant || q == dueWakeSameDue || q == dueWakeAfterDue || q == dueJobs {
		if !validQueuePlan(q, args, plan, actual, wantRows) {
			t.Fatalf("unexpected queue scan: %+v %+v", plan, actual)
		}
		return
	}
	if q == firstDue {
		if !validFirstDue(args, plan, actual, wantRows) {
			t.Fatalf("unexpected earliest policy plan: %+v %+v", plan, actual)
		}
		return
	}
	if q == listRepos {
		if !validRepoPlan(args, plan, actual, wantRows) {
			t.Fatalf("unexpected owner page plan: %+v %+v", plan, actual)
		}
		return
	}
	if wantRows >= 0 && !validLatestRows(actual, wantRows) {
		t.Fatalf("unexpected ordered limit execution: %+v, want %d", actual, wantRows)
	}
	if !validAccessPlan(q, args, plan) {
		t.Fatalf("unexpected access plan for %s: %+v", q, plan)
	}
}

type actualStep struct {
	op, task string
	rows     int
}

// TiDB v8.5.8 unistore may read one vectorized batch below the pushed
// limit. The fixture has 256 matching rows. Only one may leave the limit.
func validLatestRows(actual []actualStep, want int) bool {
	if len(actual) != 5 || want < 0 || want > 1 {
		return false
	}
	for i, op := range []string{"Projection_", "Limit_", "TableReader_", "Limit_", "TableRangeScan_"} {
		step := actual[i]
		if !strings.Contains(step.op, op) {
			return false
		}
		if i < 3 && step.task != "root" || i >= 3 && step.task != "cop[tikv]" {
			return false
		}
		if i == 4 && want == 1 {
			return step.rows >= 1 && step.rows <= 64
		}
		if step.rows != want {
			return false
		}
	}
	return true
}

func TestLatestRows(t *testing.T) {
	plan := [5]actualStep{{"Projection_8", "root", 1}, {"└─Limit_13", "root", 1}, {"TableReader_20", "root", 1}, {"Limit_19", "cop[tikv]", 1}, {"TableRangeScan_18", "cop[tikv]", 64}}
	for _, n := range []int{-1, 0, 1, 64, 65, 256} {
		p := plan
		p[4].rows = n
		if validLatestRows(p[:], 1) != (n >= 1 && n <= 64) {
			t.Fatal(n)
		}
	}
	for i := range plan {
		p := plan
		p[i].op = "Selection_1"
		if validLatestRows(p[:], 1) {
			t.Fatal(i)
		}
		p = plan
		p[i].task = ""
		if validLatestRows(p[:], 1) {
			t.Fatal(i)
		}
		p = plan
		p[i].rows = 0
		if validLatestRows(p[:], 1) {
			t.Fatal(i)
		}
	}
	if validLatestRows(plan[1:], 1) {
		t.Fatal("missing projection")
	}
	if validLatestRows(plan[:4], 1) {
		t.Fatal("missing scan")
	}
	for i := range plan {
		plan[i].rows = 0
	}
	if !validLatestRows(plan[:], 0) {
		t.Fatal("miss")
	}
	plan[4].rows = 1
	if validLatestRows(plan[:], 0) {
		t.Fatal("miss read a row")
	}
}

type planStep struct{ op, info, object string }

// Fixture arguments are plain ASCII identifiers and integers. Require the
// entire equality prefix on both ends of the sole range, not a residual filter.
func validAccessPlan(q string, args []any, plan []planStep) bool {
	ordered := q == statusQuery || q == runQuery
	ranged := ordered || q == rulesQuery || q == membersQuery
	var access, limit bool
	for _, step := range plan {
		op := step.op
		if strings.Contains(op, "TopN") || strings.Contains(op, "Sort") {
			return false
		}
		if strings.Contains(op, "Limit_") {
			if value := strings.ReplaceAll(step.info, " ", ""); ordered && value != "count:1" && value != "offset:0,count:1" {
				return false
			}
			limit = true
		}
		if strings.Contains(op, "Point_Get") {
			if ranged || access {
				return false
			}
			access = true
		}
		if !strings.Contains(op, "Scan") {
			continue
		}
		if !ranged || access || !strings.Contains(op, "RangeScan") {
			return false
		}
		table := map[string]string{membersQuery: "team_members", rulesQuery: "rulesets", runQuery: "workflow_runs", statusQuery: "commit_statuses"}[q]
		if step.object != "table:"+table || !strings.Contains(op, "TableRangeScan") {
			return false
		}
		parts := make([]string, len(args))
		for i, v := range args {
			if str, ok := v.(string); ok {
				parts[i] = fmt.Sprintf("%q", str)
			} else {
				parts[i] = fmt.Sprint(v)
			}
		}
		prefix := strings.Join(parts, " ")
		info := strings.ReplaceAll(step.info, ", ", ",")
		if !strings.HasPrefix(info, "range:["+prefix+","+prefix+"],keep order:") {
			return false
		}
		if ordered && !strings.Contains(info+",", ",keep order:true,desc,") {
			return false
		}
		access = true
	}
	return access && (!ordered || limit)
}

func TestAccessPlanShape(t *testing.T) {
	args := []any{"tenant", "ws", 1, "sha", "ci"}
	scan := planStep{op: "TableRangeScan_3", object: "table:workflow_runs", info: `range:["tenant" "ws" 1 "sha" "ci","tenant" "ws" 1 "sha" "ci"], keep order:true, desc`}
	limit := planStep{op: "Limit_1", info: "count:1"}
	if !validAccessPlan(runQuery, args, []planStep{limit, scan}) || !validAccessPlan(userQuery, nil, []planStep{{op: "Point_Get_1"}}) {
		t.Fatal("expected indexed access")
	}
	for _, bad := range [][]planStep{
		{scan}, {limit, scan, scan}, {limit, scan, {op: "Sort_1"}}, {limit, scan, {op: "TopN_2"}},
		{limit, {"TableFullScan_3", scan.info, scan.object}}, {limit, {scan.op, "range:[tenant,tenant], keep order:true, desc", scan.object}},
		{limit, {scan.op, strings.ReplaceAll(scan.info, "true", "false"), scan.object}}, {limit, {scan.op, strings.ReplaceAll(scan.info, ", desc", ""), scan.object}},
		{limit, {scan.op, scan.info, "table:commit_statuses"}}, {{op: "Limit_1", info: "count:10"}, scan},
	} {
		if validAccessPlan(runQuery, args, bad) {
			t.Fatal(bad)
		}
	}
}

func TestTiDBLatestStatusPlans(t *testing.T) {
	dsn := os.Getenv("DRIVE9_AGS_ISOLATED_TEST_DSN")
	if dsn == "" {
		t.Skip("isolated TiDB fixture required")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	k := scope{"plans-" + uuid.NewString(), "ws"}
	sha := strings.Repeat("a", 40)
	// A unique fixture with same-timestamp history and unrelated SHAs and names.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for i := 1; i <= 512; i++ {
		hash, name := sha, "ci"
		switch i % 4 {
		case 1:
			hash = strings.Repeat("b", 40)
		case 2:
			name = "other"
		}
		state := "failure"
		if i == 512 {
			state = "success"
		}
		args := []any{k.tenant, k.fs, 1, hash, name, "2026-01-01 00:00:00.123456", i, state}
		if _, err = tx.ExecContext(ctx, "INSERT INTO commit_statuses (tenant_id,fs_id,repo_id,commit_sha,context,updated_at,id,state) VALUES (?,?,?,?,?,?,?,?)", args...); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO workflow_runs (tenant_id,fs_id,repo_id,head_sha,name,updated_at,id,status,conclusion) VALUES (?,?,?,?,?,?,?,'completed',?)", args...); err != nil {
			t.Fatal(err)
		}
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{statusQuery, runQuery} {
		for name, n := range map[string]int{"ci": 1, "absent": 0} {
			args := []any{k.tenant, k.fs, 1, sha, name}
			checkPlan(t, ctx, db, "EXPLAIN ANALYZE ", q, n, args...)
			var stamp, status, result string
			dest := []any{&stamp, &result}
			if q == runQuery {
				dest = []any{&stamp, &status, &result}
			}
			err = db.QueryRowContext(ctx, q, args...).Scan(dest...)
			if n == 0 && !errors.Is(err, sql.ErrNoRows) || n == 1 && (err != nil || result != "success") {
				t.Fatal(q, name, result, err)
			}
		}
	}
}

func TestTiDBOwner(t *testing.T) {
	for _, kind := range []string{"workspace_owner", "scoped_api_key", "credential_lineage"} {
		t.Run(kind, func(t *testing.T) { testTiDBCreation(t, kind) })
	}
}

func testTiDBCreation(t *testing.T, kind string) {
	dsn := os.Getenv("DRIVE9_AGS_ISOLATED_TEST_DSN")
	if dsn == "" {
		t.Skip("isolated TiDB fixture required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	tenant := "fixture-" + uuid.NewString()
	var replicas []*Authority
	for range 2 {
		s, e := Open(dsn)
		if e != nil {
			t.Fatal(e)
		}
		defer s.Close()
		a, e := s.SmartAuthority()
		if e != nil {
			t.Fatal(e)
		}
		replicas = append(replicas, a)
	}
	for _, fs := range []string{"ws", "other"} {
		r := initRequest(false)
		r.TenantId = tenant
		r.FsId = fs
		if _, e := replicas[0].Initialize(ctx, r); e != nil {
			t.Fatal(e)
		}
	}
	makeStart := func(id string) *pb.SessionStart {
		r := ownerStart()
		r.Scope.TenantId = tenant
		r.SessionId = strings.Repeat(id, 64)
		r.OpId = id
		return r
	}
	starts := [2]*pb.SessionStart{makeStart("a"), makeStart("b")}
	for _, s := range starts {
		s.Principal.SubjectType = kind
		switch kind {
		case "scoped_api_key":
			s.Principal.ApiKeyId = "k"
			s.Principal.SubjectId = "drive9_apikey:k"
		case "credential_lineage":
			s.Principal.SubjectId = "iam:actor"
		}
	}
	if shardFor("a") == shardFor("b") {
		t.Fatal("expected distinct gate shards")
	}
	var wg sync.WaitGroup
	begin := make(chan struct{})
	for i, a := range replicas {
		wg.Go(func() {
			r := starts[i]
			<-begin
			if epoch, e := a.Admit(ctx, r); e != nil || epoch != 1 {
				t.Error(epoch, e)
				return
			}
			if e := a.Check(ctx, r, 1); e != nil {
				t.Error(e)
			}
		})
	}
	close(begin)
	wg.Wait()
	var attempts [2]*discovery
	startRepo := make(chan struct{})
	for i, a := range replicas {
		r := starts[i]
		route, err := gateway.OwnerDiscovery(r)
		if err != nil {
			t.Fatal(err)
		}
		d := &discovery{a: a, start: r, epoch: 1, k: scope{tenant, "ws"}, route: route}
		attempts[i] = d
		wg.Go(func() {
			<-startRepo
			if err := d.reserve(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	close(startRepo)
	wg.Wait()
	first, second := attempts[0], attempts[1]
	if !first.creating {
		first, second = second, first
	}
	if !first.creating || second.creating || first.current != second.current || first.current.id != 1 || first.current.ready {
		t.Fatal(first.current, second.current)
	}
	for i, a := range replicas {
		if e := a.Check(ctx, starts[i], 1); e != nil {
			t.Fatal(e)
		}
	}
	if e := second.transition(ctx, false); e != nil {
		t.Fatal(e)
	}
	if e := first.transition(ctx, true); !errors.Is(e, errState) {
		t.Fatal("stale attempt", e)
	}
	if e := second.transition(ctx, true); e != nil {
		t.Fatal(e)
	}
	for i, a := range replicas {
		if e := a.Check(ctx, starts[i], 1); e != nil {
			t.Fatal(e)
		}
	}
	if epoch, err := replicas[0].Admit(ctx, makeStart("c")); err != nil || epoch != 1 {
		t.Fatal("real owner after creation", err)
	}
	for _, fs := range []string{"ws", "other"} {
		e := replicas[0].run(ctx, scope{tenant, fs}, func(ctx context.Context, tx *sql.Tx) error {
			var n int64
			if e := tx.QueryRowContext(ctx, lockSequence, tenant, fs, "repo").Scan(&n); e != nil {
				return e
			}
			if fs == "ws" && n != 2 || fs == "other" && n != 1 {
				return errState
			}
			var ready bool
			var id, gen int64
			var op, initial string
			err := tx.QueryRowContext(ctx, lookupRepo, tenant, fs, "gs1", "demo").Scan(&id, &op, &ready, &gen, &initial)
			if fs == "ws" && (err != nil || !ready || id != 1 || gen != 3 || op != second.current.op || initial != "main") || fs == "other" && !errors.Is(err, sql.ErrNoRows) {
				return errState
			}
			if e := tx.QueryRowContext(ctx, lockSequence, tenant, fs, "user").Scan(&n); e != nil {
				return e
			}
			want := int64(2)
			if kind != "workspace_owner" && fs == "ws" {
				want = 3
				var id int64
				if err := tx.QueryRowContext(ctx, mapping, tenant, fs, kind, starts[0].Principal.SubjectId, 3).Scan(&id); err != nil || id != 2 {
					return errState
				}
			}
			if fs == "ws" && n != want || fs == "other" && n != 1 {
				return errState
			}
			login, ue := ownerLogin(ctx, tx, scope{tenant, fs}, 1)
			var owner int64
			var name, full, branch string
			var archived, disabled bool
			re := tx.QueryRowContext(ctx, lockBusinessRepo, tenant, fs, 1).Scan(&owner, &name, &full, &branch, &archived, &disabled)
			if fs == "ws" && (ue != nil || login != "owner-gs1" || re != nil || owner != 1 || name != "demo" || full != "owner-gs1/demo" || branch != "refs/heads/main" || archived || disabled) || fs == "other" && (!errors.Is(ue, sql.ErrNoRows) || !errors.Is(re, sql.ErrNoRows)) {
				return errState
			}
			e := verifyOwner(ctx, tx, scope{tenant, fs}, "gs1", 1, 3)
			if fs == "other" {
				if !errors.Is(e, gateway.ErrDenied) {
					return errState
				}
				return nil
			}
			return e
		})
		if e != nil {
			t.Fatal(e)
		}
	}
	// The same wire owner must be able to finish an identically named
	// repository in a second space without taking over the first owner.
	next := makeStart("d")
	next.Principal.Space = "gs2"
	next.HttpRequest.Path = "/gs2/demo.git/info/refs"
	a := replicas[1]
	epoch, err := a.Admit(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	route, err := gateway.OwnerDiscovery(next)
	if err != nil {
		t.Fatal(err)
	}
	k := scope{tenant, "ws"}
	d := &discovery{a: a, start: next, epoch: epoch, k: k, route: route}
	if err = d.reserve(ctx); err != nil || !d.creating || d.current.id != 2 {
		t.Fatal(d.current, err)
	}
	if err = d.transition(ctx, true); err != nil {
		t.Fatal(err)
	}
	if err = replicas[0].Check(ctx, next, epoch); err != nil {
		t.Fatal(err)
	}
	if err = replicas[1].Check(ctx, starts[0], 1); err != nil {
		t.Fatal(err)
	}
	err = a.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		var uid int64
		if err := tx.QueryRowContext(ctx, mapping, tenant, k.fs, "workspace_owner", "drive9_owner:ws:gs2", 3).Scan(&uid); err != nil {
			return err
		}
		if uid <= 1 {
			return errState
		}
		q := policyRead{tx, k, 2}
		target := readTarget{id: 2, owner: uid, space: "gs2", name: "demo"}
		const base = "https://host/git/gs2"
		for _, filter := range []readTarget{target, {owner: uid, space: "gs2"}} {
			page, e := q.repoPage(ctx, filter, base, "", 30)
			if e != nil {
				return e
			}
			if len(page) != 1 || page[0].(map[string]any)["id"] != int64(2) || page[0].(map[string]any)["clone_url"] != base+"/demo.git" {
				return errState
			}
			page, e = q.repoPage(ctx, filter, base, "demo", 30)
			if e != nil {
				return e
			}
			if len(page) != 0 {
				return errState
			}
		}
		_, err := q.repoJSON(ctx, target, base)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}

	// A retry takes over the aborted operation in place. A later recovery
	// of its committed bind must use that attempt's branch, not its own.
	var attempt *discovery
	for i, id := range []string{"e", "f", "1"} {
		st := makeStart(id)
		st.Principal.Space = "gs3"
		st.HttpRequest = &pb.HttpRequestMeta{Method: "POST", Path: "/api/v3/user/repos", HasBody: true}
		replica := replicas[i%2]
		epoch, e := replica.Admit(ctx, st)
		if e != nil {
			t.Fatal(e)
		}
		attempt = &discovery{a: replica, start: st, k: k, epoch: epoch, route: gateway.SmartRequest{Space: "gs3", Repo: "demo"}, create: &createRequest{Name: "demo", DefaultBranch: "topic/" + id}}
		if e = attempt.reserve(ctx); e != nil || attempt.current.id != 3 || attempt.creating != (i == 0) {
			t.Fatal(attempt.current, e)
		}
		if i == 0 {
			continue
		}
		if attempt.current.branch != "topic/"+[]string{"", "e", "f"}[i] {
			t.Fatal(attempt.current)
		}
		if e = attempt.transition(ctx, i == 2); e != nil {
			t.Fatal(e)
		}
	}
	err = replicas[1].run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		var stored reservation
		if e := stored.load(ctx, tx, k, attempt.route, 3); e != nil {
			return e
		}
		if !stored.ready || stored.branch != "topic/f" || stored.op != "create:f" || stored.id != 3 {
			return errState
		}
		var owner int64
		var name, full, branch string
		var archived, disabled bool
		if e := tx.QueryRowContext(ctx, repoQuery, k.tenant, k.fs, stored.id).Scan(&owner, &name, &full, &branch, &archived, &disabled); e != nil {
			return e
		}
		if branch != "refs/heads/topic/f" || full != "owner-gs3/demo" {
			return errState
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Both tenants deliberately reuse the FS, principal, repository, session and
// operation identifiers. Only the tenant component of the scope differs.
func TestTiDBTenantEpochIsolation(t *testing.T) {
	dsn := os.Getenv("DRIVE9_AGS_ISOLATED_TEST_DSN")
	if dsn == "" {
		t.Skip("isolated TiDB fixture required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	openReplica := func() *Authority {
		s, err := Open(dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		a, err := s.SmartAuthority()
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	writer, coordinator := openReplica(), openReplica()
	reserve := func() *discovery {
		init := initRequest(false)
		init.TenantId = "fixture-" + uuid.NewString()
		if _, err := coordinator.Initialize(ctx, init); err != nil {
			t.Fatal(err)
		}
		st := ownerStart()
		st.Scope.TenantId = init.TenantId
		epoch, err := writer.Admit(ctx, st)
		if err != nil || epoch != 1 {
			t.Fatal(epoch, err)
		}
		d := &discovery{a: writer}
		bind, err := d.ResolveRepository(ctx, st, epoch, pb.RepoSlot_REPO_SLOT_PRIMARY)
		if err != nil || !bind.GetCreateIfMissing() || bind.GetRepoId() != "1" {
			t.Fatal(bind, err)
		}
		return d
	}
	a, b := reserve(), reserve()
	if err := coordinator.Check(ctx, a.start, 1); err != nil {
		t.Fatal(err)
	}
	change := &pb.CoordinateAuthEpochRequest{TenantId: a.k.tenant, FsId: a.k.fs, FsGeneration: a.start.Scope.FsGeneration, ChangeId: "revoke", BumpMetaEpoch: true}
	for range 2 {
		out, err := coordinator.Bump(ctx, change)
		if err != nil || out.GetMetaAuthEpoch() != 2 {
			t.Fatal(out, err)
		}
	}
	if err := writer.Check(ctx, a.start, 1); !errors.Is(err, gateway.ErrDenied) {
		t.Fatal("old reader", err)
	}
	if err := a.transition(ctx, true); !errors.Is(err, gateway.ErrDenied) {
		t.Fatal("old writer", err)
	}
	if err := b.transition(ctx, true); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.Check(ctx, b.start, 1); err != nil {
		t.Fatal(err)
	}
	for _, d := range []*discovery{a, b} {
		if err := writer.run(ctx, d.k, d.lookup); err != nil {
			t.Fatal(err)
		}
		if d.current.ready != (d == b) {
			t.Fatal("unexpected repository state", d.current.ready)
		}
	}
}

func validRepoPlan(args []any, plan []planStep, actual []actualStep, want int) bool {
	if len(plan) == 0 || len(plan) != len(actual) || actual[0].rows != want {
		return false
	}
	prefix := fmt.Sprintf("%q %q %v 0", args[0], args[1], args[2])
	span := fmt.Sprintf("range:(%s %q,%s +inf],keep order:true", prefix, args[4], prefix)
	scan, limit := false, false
	for i, s := range plan {
		info := strings.ReplaceAll(s.info, ", ", ",")
		switch {
		case strings.Contains(s.op, "Sort"), strings.Contains(s.op, "TopN"), strings.Contains(s.op, "Selection"):
			return false
		case strings.Contains(s.op, "Limit_"):
			count := fmt.Sprintf("count:%v", args[5])
			if info != count && info != "offset:0,"+count || actual[i].rows != want {
				return false
			}
			limit = true
		case strings.Contains(s.op, "IndexRangeScan_"):
			if scan || !strings.Contains(s.object, "table:repositories, index:by_owner_active_name(") || !strings.HasPrefix(info+",", span+",") || strings.Contains(info, ",desc") {
				return false
			}
			scan = true
			if actual[i].rows < want || actual[i].rows > 100 || want == 0 && actual[i].rows != 0 {
				return false
			}
		case strings.Contains(s.op, "TableRowIDScan_"):
			if actual[i].rows != want {
				return false
			}
		case strings.Contains(s.op, "Scan"):
			return false
		}
	}
	return scan && limit
}

func TestTiDBRepoPagePlan(t *testing.T) {
	dsn := os.Getenv("DRIVE9_AGS_ISOLATED_TEST_DSN")
	if dsn == "" {
		t.Skip("isolated TiDB fixture required")
	}
	db, e := sql.Open("mysql", dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	tenant := "fixture-" + uuid.NewString()
	var args []any
	for i := 1; i <= 512; i++ {
		name := fmt.Sprintf("repo%04d", i)
		args = append(args, tenant, "ws", i, 1, name, "owner-gs1/"+name, "main", false, i%2 == 0)
	}
	const insert = "INSERT INTO repositories (tenant_id,fs_id,id,owner_id,name,full_name,default_branch,archived,disabled) VALUES "
	if _, e = db.ExecContext(ctx, insert+strings.TrimSuffix(strings.Repeat("(?,?,?,?,?,?,?,?,?),", 512), ","), args...); e != nil {
		t.Fatal(e)
	}
	for after, want := range map[string]int{"repo0001": 30, "repo0512": 0} {
		checkPlan(t, ctx, db, "EXPLAIN ANALYZE ", listRepos, want, tenant, "ws", 1, false, after, 30)
	}
}

func TestRepoPlanShape(t *testing.T) {
	args := []any{"tenant", "ws", 1, false, "before", 30}
	limit := planStep{op: "Limit_1", info: "count:30"}
	scan := planStep{op: "IndexRangeScan_2", object: "table:repositories, index:by_owner_active_name(tenant_id, fs_id, owner_id, disabled, name)", info: `range:("tenant" "ws" 1 0 "before","tenant" "ws" 1 0 +inf], keep order:true`}
	actual := []actualStep{{rows: 30}, {rows: 64}}
	if !validRepoPlan(args, []planStep{limit, scan}, actual, 30) {
		t.Fatal("valid page")
	}
	for _, bad := range []string{"before", " 0 ", "keep order:true"} {
		s := scan
		s.info = strings.Replace(s.info, bad, "", 1)
		if validRepoPlan(args, []planStep{limit, s}, actual, 30) {
			t.Fatal(bad)
		}
	}
	actual[1].rows = 101
	if validRepoPlan(args, []planStep{limit, scan}, actual, 30) {
		t.Fatal("unbounded scan")
	}
}

// TxA finishes the first item, then TxB commits a second policy before
// TxA locks the wake row. The older completion must preserve the new wake.
func TestTiDBProtectionWake(t *testing.T) {
	dsn := os.Getenv("DRIVE9_AGS_ISOLATED_TEST_DSN")
	if dsn == "" {
		t.Skip("isolated TiDB fixture required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	open := func() *Store {
		s, err := Open(dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	a, b := open(), open()
	r := initRequest(false)
	r.TenantId = "fixture-" + uuid.NewString()
	if out, err := a.Initialize(ctx, r); err != nil || out.GetMetaAuthEpoch() != 1 {
		t.Fatal(out, err)
	}
	k := scope{r.TenantId, r.FsId}
	target := readTarget{1, 1, "gs1", "demo"}
	start := func(id string, epoch int64) *pb.SessionStart {
		st := ownerStart()
		st.OpId = id
		st.SessionId = strings.Repeat(id, 64)
		st.Scope.TenantId = k.tenant
		if err := b.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
			if epoch == 1 {
				if err := exactlyOne(tx.ExecContext(ctx, insertBusinessRepo, k.tenant, k.fs, 1, 1, "demo", "owner-gs1/demo", "refs/heads/main", false, false)); err != nil {
					return err
				}
			}
			return exactlyOne(tx.ExecContext(ctx, claim, k.tenant, k.fs, st.SessionId, 3, id, st.Limits.DeadlineUnixMs, 1, epoch, st.Principal.SubjectType, st.Principal.SubjectId, make([]byte, 32)))
		}); err != nil {
			t.Fatal(err)
		}
		return st
	}
	one := start("a", 1)
	if err := a.commitProtection(ctx, one, 1, target, "main", nil); !errors.Is(err, gateway.ErrNotFound) {
		t.Fatal(err)
	}
	if err := a.commitProtection(ctx, one, 1, target, "main", &protectionRow{restriction: `{"users":["x"]}`}); err != nil {
		t.Fatal(err)
	}
	two := start("b", 2)
	j1, j2 := policyJob{k, "policy:a", 3}, policyJob{k, "policy:b", 3}
	err := a.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := j1.save(ctx, tx, "done", time.Now().UnixMilli()); err != nil {
			return err
		}
		if err := b.commitProtection(ctx, two, 2, target, "main", nil); err != nil {
			return err
		}
		return refreshWake(ctx, tx, k)
	})
	if err != nil {
		t.Fatal(err)
	}
	check := func(want bool) {
		t.Helper()
		err := a.run(ctx, k, func(ctx context.Context, tx *sql.Tx) error {
			q := policyRead{tx, k, 1}
			var pending bool
			var due, first int64
			if err := q.row(ctx, lockDue, bucketFor(k)).Scan(&pending, &due); err != nil {
				return err
			}
			if pending != want {
				return errState
			}
			err := q.row(ctx, firstDue, "pending").Scan(&first)
			if !want && errors.Is(err, sql.ErrNoRows) && due == 0 {
				return nil
			}
			if !want || err != nil || first <= 0 || due != first {
				return errState
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	check(true)
	if result, err := a.finishPolicy(ctx, j2, "pending"); result != "pending" || err != nil {
		t.Fatal(result, err)
	}
	check(true)
	if result, err := b.finishPolicy(ctx, j2, "terminal"); result != "terminal" || err != nil {
		t.Fatal(result, err)
	}
	if result, err := a.finishPolicy(ctx, j2, "pending"); result != "terminal" || err != nil {
		t.Fatal(result, err)
	}
	check(false)
}

func validFirstDue(args []any, plan []planStep, actual []actualStep, want int) bool {
	if len(plan) == 0 || len(plan) != len(actual) || len(args) != 3 || actual[0].rows != want {
		return false
	}
	key := fmt.Sprintf("%q %q %q", args[0], args[1], args[2])
	span := "range:[" + key + "," + key + "],keep order:true,"
	scan, limit := false, false
	for i, step := range plan {
		info := strings.ReplaceAll(step.info, ", ", ",")
		switch {
		case strings.Contains(step.op, "IndexRangeScan_"):
			if scan || !strings.HasPrefix(step.object, "table:ags_policy_coordinations, index:by_state_due(") || !strings.HasPrefix(info+",", span) || strings.Contains(info, ",desc") || actual[i].rows < want || actual[i].rows > 64 || want == 0 && actual[i].rows != 0 {
				return false
			}
			scan = true
		case strings.Contains(step.op, "Limit_"):
			if info != "count:1" && info != "offset:0,count:1" || actual[i].rows != want {
				return false
			}
			limit = true
		case strings.Contains(step.op, "IndexReader_"), strings.Contains(step.op, "Projection_"):
			if actual[i].rows != want {
				return false
			}
		default:
			return false
		}
	}
	return scan && limit
}

func TestTiDBFirstDuePlan(t *testing.T) {
	dsn := os.Getenv("DRIVE9_AGS_ISOLATED_TEST_DSN")
	if dsn == "" {
		t.Skip("isolated TiDB fixture required")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	tenant := "fixture-" + uuid.NewString()
	var args []any
	for i := range 1024 {
		fs, state := "busy", "pending"
		if i%2 == 0 {
			fs, state = "empty", "done"
		}
		args = append(args, tenant, fs, fmt.Sprintf("policy:%04d", i), 3, state, 0, i+1, 1)
	}
	const insert = "INSERT INTO ags_policy_coordinations (tenant_id,fs_id,change_id,fs_generation,state,attempts,next_due,updated_ms) VALUES "
	if _, err := db.ExecContext(ctx, insert+strings.TrimSuffix(strings.Repeat("(?,?,?,?,?,?,?,?),", 1024), ","), args...); err != nil {
		t.Fatal(err)
	}
	for fs, want := range map[string]int{"busy": 1, "empty": 0} {
		checkPlan(t, ctx, db, "EXPLAIN ANALYZE ", firstDue, want, tenant, fs, "pending")
	}
}

func TestFirstDuePlanShape(t *testing.T) {
	args := []any{"t", "ws", "pending"}
	index := planStep{op: "IndexRangeScan_3", object: "table:ags_policy_coordinations, index:by_state_due(tenant_id, fs_id, state, next_due, change_id)", info: `range:["t" "ws" "pending","t" "ws" "pending"], keep order:true`}
	plan := []planStep{{op: "IndexReader_1"}, {op: "Limit_2", info: "count:1"}, index}
	rows := []actualStep{{rows: 1}, {rows: 1}, {rows: 64}}
	if !validFirstDue(args, plan, rows, 1) {
		t.Fatal("valid plan")
	}
	for _, invalid := range []string{"TopN_3", "Sort_3", "Selection_3", "TableFullScan_3"} {
		plan[2].op = invalid
		if validFirstDue(args, plan, rows, 1) {
			t.Fatal(invalid)
		}
	}
	plan[2] = index
	if validFirstDue([]any{"t", "other", "pending"}, plan, rows, 1) {
		t.Fatal("wrong workspace")
	}
	rows[2].rows = 65
	if validFirstDue(args, plan, rows, 1) {
		t.Fatal("unbounded scan")
	}
}

func validQueuePlan(q string, args []any, plan []planStep, actual []actualStep, want int) bool {
	if len(plan) == 0 || len(plan) != len(actual) || actual[0].rows != want {
		return false
	}
	index, count := "table:outbox_wakeup, index:due(", "count:32"
	var span string
	switch q {
	case dueWakeSameTenant, dueWakeSameDue:
		key := fmt.Sprintf("%v 1 %v", args[0], args[1])
		if q == dueWakeSameTenant {
			key += fmt.Sprintf(" %q", args[2])
		}
		span = fmt.Sprintf("range:(%s %q,%s +inf]", key, args[len(args)-1], key)
	case dueWakeAfterDue:
		span = fmt.Sprintf("range:(%v 1 %v,%v 1 %v]", args[0], args[1], args[0], args[2])
	case dueJobs:
		key := fmt.Sprintf("%q %q %q", args[0], args[1], args[2])
		index = "table:ags_policy_coordinations, index:by_state_due("
		count = "count:4"
		span = fmt.Sprintf("range:[%s -inf,%s %v]", key, key, args[3])
	default:
		return false
	}
	span += ",keep order:true,"
	scan, limit := false, false
	for i, s := range plan {
		info := strings.ReplaceAll(s.info, ", ", ",")
		switch {
		case strings.Contains(s.op, "IndexRangeScan_"):
			if scan || !strings.HasPrefix(s.object, index) || !strings.HasPrefix(info+",", span) || strings.Contains(info, ",desc") || actual[i].rows < want || actual[i].rows > 64 || want == 0 && actual[i].rows != 0 {
				return false
			}
			scan = true
		case strings.Contains(s.op, "Limit_"):
			if info != count && info != "offset:0,"+count || actual[i].rows != want {
				return false
			}
			limit = true
		case strings.Contains(s.op, "TableRowIDScan_"), strings.Contains(s.op, "IndexLookUp_"):
			if q != dueJobs || actual[i].rows != want {
				return false
			}
		case strings.Contains(s.op, "Projection_"), strings.Contains(s.op, "IndexReader_"):
			if actual[i].rows != want {
				return false
			}
		default:
			return false
		}
	}
	return scan && limit
}

func TestTiDBPolicyQueuePlans(t *testing.T) {
	dsn := os.Getenv("DRIVE9_AGS_ISOLATED_TEST_DSN")
	if dsn == "" {
		t.Skip("isolated TiDB fixture required")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	tenant := "fixture-" + uuid.NewString()
	var wake, jobs []any
	const bucket = 27
	for n := 0; len(wake) < 512*5; n++ {
		k := scope{tenant, fmt.Sprintf("ws%d", n)}
		if bucketFor(k) != bucket {
			continue
		}
		wake = append(wake, k.tenant, k.fs, bucket, true, 100)
		jobs = append(jobs, tenant, "busy", fmt.Sprintf("policy:%d", n), 3, "pending", 0, 100, 100)
	}
	for q, args := range map[string][]any{seedWake: wake, putPending: jobs} {
		prefix, values, _ := strings.Cut(q, " VALUES ")
		if _, err := db.ExecContext(ctx, prefix+" VALUES "+strings.TrimSuffix(strings.Repeat(values+",", 512), ","), args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, now := range []int{99, 100} {
		n := 0
		if now == 100 {
			n = 1
		}
		checkPlan(t, ctx, db, "EXPLAIN ANALYZE ", dueWakeAfterDue, 32*n, bucket, -1, now)
		checkPlan(t, ctx, db, "EXPLAIN ANALYZE ", dueWakeSameTenant, 32*n, bucket, now, tenant, "a")
		checkPlan(t, ctx, db, "EXPLAIN ANALYZE ", dueWakeSameDue, 32*n, bucket, now, "a")
		checkPlan(t, ctx, db, "EXPLAIN ANALYZE ", dueJobs, 4*n, tenant, "busy", "pending", now)
	}
}

func TestQueuePlanShape(t *testing.T) {
	plan := []planStep{{op: "Limit_1", info: "count:32"}, {op: "IndexRangeScan_2", object: "table:outbox_wakeup, index:due(bucket, has_pending, next_due, tenant_id, fs_id)", info: "range:(27 1 -1,27 1 100], keep order:true"}}
	actual := []actualStep{{rows: 32}, {rows: 64}}
	if !validQueuePlan(dueWakeAfterDue, []any{27, -1, 100}, plan, actual, 32) || validQueuePlan(dueWakeAfterDue, []any{27, -1, 99}, plan, actual, 32) || validQueuePlan(dueWakeAfterDue, []any{28, -1, 100}, plan, actual, 32) {
		t.Fatal("wake range")
	}
	plan[0].info = "count:4"
	actual[0].rows = 4
	plan[1].object = "table:ags_policy_coordinations, index:by_state_due(tenant_id,fs_id,state,next_due,change_id)"
	plan[1].info = `range:["t" "ws" "pending" -inf,"t" "ws" "pending" 100],keep order:true`
	args := []any{"t", "ws", "pending", 100}
	if !validQueuePlan(dueJobs, args, plan, actual, 4) {
		t.Fatal("job range")
	}
	actual[1].rows = 65
	if validQueuePlan(dueJobs, args, plan, actual, 4) {
		t.Fatal("overscan")
	}
}

func TestTiDBPulls(t *testing.T) {
	dsn := os.Getenv("DRIVE9_AGS_ISOLATED_TEST_DSN")
	if dsn == "" {
		t.Skip("isolated TiDB fixture required")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	k := scope{"fixture-" + uuid.NewString(), "ws"}
	if _, err = db.ExecContext(ctx, insertBusinessRepo, k.tenant, k.fs, 1, 1, "demo", "owner-gs1/demo", "main", false, false); err != nil {
		t.Fatal(err)
	}
	store, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	p := pull{State: "open", Title: "test", Body: strings.Repeat("x", 65536), Head: pullRef{"topic", strings.Repeat("1", 40)}, Base: pullRef{"main", strings.Repeat("2", 40)}}
	var created, duplicate atomic.Int32
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			err := store.run(ctx, k, func(c context.Context, tx *sql.Tx) error {
				got, e := (policyRead{tx, k, 1}).createPull(c, p, 1, 1)
				if e == nil && got.Number != 1 {
					t.Error(got.Number)
				}
				return e
			})
			switch err {
			case nil:
				created.Add(1)
			case errDuplicatePull:
				duplicate.Add(1)
			default:
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if created.Load() != 1 || duplicate.Load() != 1 {
		t.Fatal(created.Load(), duplicate.Load())
	}
	run := func(fn func(context.Context, policyRead) error) {
		t.Helper()
		if err := store.run(ctx, k, func(c context.Context, tx *sql.Tx) error { return fn(c, policyRead{tx, k, 1}) }); err != nil {
			t.Fatal(err)
		}
	}
	p.Number = 1
	run(func(c context.Context, q policyRead) error {
		got, e := readPull(q.row(c, pullByNumber, 1, 1))
		if e != nil || got != p {
			t.Fatal("snapshot", e)
		}
		p.pending, p.merge, p.head, p.base = "merge1", strings.Repeat("3", 40), p.Head.SHA, p.Base.SHA
		return q.stage(c, p, 2)
	})
	run(func(c context.Context, q policyRead) error {
		if list, e := q.pulls(c, pullPage{"open", 2, 1}); e != nil || len(list) != 1 || list[0].Number != p.Number || list[0].State != "open" || list[0].Merged {
			t.Fatal("expected one open pull during pending merge", e)
		}
		_, e := q.resolve(c, p, false, 3)
		return e
	})
	run(func(c context.Context, q policyRead) error {
		p.pending = "unsent"
		return q.stage(c, p, 3)
	})
	st := ownerStart()
	st.Scope.TenantId, st.OpId = k.tenant, p.pending
	st.Limits.DeadlineUnixMs = 1
	if _, err = db.ExecContext(ctx, seedGate, k.tenant, k.fs, shardFor(st.OpId), 8, false, st.Scope.FsGeneration); err != nil {
		t.Fatal(err)
	}
	req := pullRequest{store: store, st: st, epoch: 7, readTarget: readTarget{id: 1}, route: gateway.RESTRequest{Number: 1}, staged: p}
	req.staged.head = strings.Repeat("4", 40)
	if req.clearUnsent(ctx) == nil {
		t.Fatal("stale fence cleared")
	}
	req.staged = p
	if err = req.clearUnsent(ctx); err != nil {
		t.Fatal(err)
	}
	run(func(c context.Context, q policyRead) error {
		got, e := readPull(q.row(c, pullByNumber, 1, 1))
		if e != nil || got.pending != "" || got.Head != p.Head || got.Base != p.Base || got.Merged {
			t.Fatal("cleanup", e)
		}
		p.pending = "merge2"
		if err := q.stage(c, p, 4); err != nil {
			return err
		}
		stale := p
		stale.pending = "merge1"
		if _, e := q.resolve(c, stale, true, 5); e == nil {
			t.Fatal("stale resolution")
		}
		_, e = q.resolve(c, p, true, 5)
		return e
	})
	run(func(c context.Context, q policyRead) error {
		list, e := q.pulls(c, pullPage{"closed", 2, 1})
		if e != nil || len(list) != 1 || !list[0].Merged || list[0].MergeSHA != p.merge {
			t.Fatal("closed", e)
		}
		next, e := q.createPull(c, p, 1, 6)
		if e != nil || next.Number != 2 {
			t.Fatal("reopen", e)
		}
		return nil
	})
	checkAccessPlan(t, ctx, db, lockPullNumber, k.tenant, k.fs, 1)
	checkAccessPlan(t, ctx, db, pullByNumber, k.tenant, k.fs, 1, 1)
	var args []any
	for n := 3; n <= 514; n++ {
		head := fmt.Sprintf("feature-%d", n)
		args = append(args, k.tenant, k.fs, 1, n, "open", pairHash(head, "main"), false, "title", "", head, "main", p.Head.SHA, p.Base.SHA, "", 1, "", "", "", "", 1, 1, 0)
	}
	prefix, values, _ := strings.Cut(insertPull, " VALUES ")
	if _, err = db.ExecContext(ctx, prefix+" VALUES "+strings.TrimSuffix(strings.Repeat(values+",", 512), ","), args...); err != nil {
		t.Fatal(err)
	}
	for before, want := range map[int]int{400: 30, 1: 0} {
		checkPlan(t, ctx, db, "EXPLAIN ANALYZE ", pullList, want, k.tenant, k.fs, 1, before, 30)
		checkPlan(t, ctx, db, "EXPLAIN ANALYZE ", pullByState, want, k.tenant, k.fs, 1, "open", before, 30)
	}
	for head, want := range map[string]int{"topic": 1, "missing": 0} {
		checkPlan(t, ctx, db, "EXPLAIN ANALYZE ", pullByPair, want, k.tenant, k.fs, 1, "open", pairHash(head, "main"))
	}
}

func validPullPlan(q string, args []any, plan []planStep, actual []actualStep, want int) bool {
	if len(plan) == 0 || len(plan) != len(actual) || actual[0].rows != want {
		return false
	}
	prefix := fmt.Sprintf("%q %q %v", args[0], args[1], args[2])
	index := "table:repository_pull_requests"
	scanOp := "TableRangeScan_"
	if q != pullList {
		prefix += fmt.Sprintf(" %q", args[3])
		scanOp = "IndexRangeScan_"
	}
	var span, count string
	switch q {
	case pullByPair:
		index += ", index:by_state_pair(tenant_id, fs_id, repo_id, state, pair_hash, number)"
		prefix += fmt.Sprintf(" %q", args[4])
		span = fmt.Sprintf("range:[%s,%s], keep order:true,", prefix, prefix)
		count = "count:8"
	case pullByState, pullList:
		if q == pullByState {
			index += ", index:by_state_num(tenant_id, fs_id, repo_id, state, number)"
		}
		span = fmt.Sprintf("range:[%s -inf,%s %v), keep order:true, desc,", prefix, prefix, args[len(args)-2])
		count = fmt.Sprintf("count:%v", args[len(args)-1])
	default:
		return false
	}
	scan, limit := false, false
	for i, s := range plan {
		op := strings.TrimLeft(s.op, " │└─├")
		if strings.HasPrefix(op, scanOp) {
			if scan || s.object != index || !strings.HasPrefix(s.info+",", span) || q == pullByPair && strings.Contains(s.info, ", desc") {
				return false
			}
			if actual[i].rows < want || actual[i].rows > 100 || want == 0 && actual[i].rows != 0 || q == pullByPair && actual[i].rows != want {
				return false
			}
			scan = true
			continue
		}
		if actual[i].rows != want {
			return false
		}
		switch {
		case strings.HasPrefix(op, "Limit_"):
			info := strings.ReplaceAll(s.info, ", ", ",")
			if info != count && info != "offset:0,"+count {
				return false
			}
			limit = true
		case strings.HasPrefix(op, "Projection_"):
		case strings.HasPrefix(op, "TableReader_"):
			if q != pullList {
				return false
			}
		case strings.HasPrefix(op, "IndexLookUp_"), strings.HasPrefix(op, "TableRowIDScan_"):
			if q == pullList {
				return false
			}
		default:
			return false
		}
	}
	return scan && limit
}

func TestPullPlanShape(t *testing.T) {
	hash := pairHash("topic", "main")
	args := []any{"t", "ws", 1, "open", hash}
	prefix := fmt.Sprintf(`"t" "ws" 1 "open" %q`, hash)
	limit := planStep{op: "Limit_1", info: "count:8"}
	scan := planStep{op: "IndexRangeScan_2", object: "table:repository_pull_requests, index:by_state_pair(tenant_id, fs_id, repo_id, state, pair_hash, number)", info: "range:[" + prefix + "," + prefix + "], keep order:true"}
	actual := []actualStep{{rows: 1}, {rows: 1}}
	valid := func(a, b planStep) bool { return validPullPlan(pullByPair, args, []planStep{a, b}, actual, 1) }
	if !valid(limit, scan) {
		t.Fatal("pair plan")
	}
	if valid(planStep{op: "Projection_1"}, scan) || validPullPlan(pullByPair, args, []planStep{limit, {op: "Unexpected_1"}, scan}, append(actual, actual[0]), 1) {
		t.Fatal("missing limit or unknown operator")
	}
	for _, n := range []int{1, 2} {
		bad := scan
		bad.info = strings.Replace(scan.info, fmt.Sprintf("%q", hash), "", n)
		if valid(limit, bad) {
			t.Fatal("missing pair bound", n)
		}
	}
	page := []any{"t", "ws", 1, 5, 30}
	limit.info = "count:30"
	scan = planStep{op: "TableRangeScan_2", object: "table:repository_pull_requests", info: `range:["t" "ws" 1 -inf,"t" "ws" 1 5), keep order:true, desc`}
	if !validPullPlan(pullList, page, []planStep{limit, scan}, actual, 1) {
		t.Fatal("primary range")
	}
	scan.object += ", index:by_state_num(tenant_id, fs_id, repo_id, state, number)"
	if validPullPlan(pullList, page, []planStep{limit, scan}, actual, 1) {
		t.Fatal("secondary index on all states")
	}
}
