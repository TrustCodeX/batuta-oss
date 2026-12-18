package main

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestPostgresRevisionChangeDuringPreparation(t *testing.T) {
	db, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	// Hold the fence so the other writer prepares the old snapshot, then
	// publish a new row before letting it acquire the fence.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var pid int
	if err = tx.QueryRow("SELECT pg_backend_pid() FROM batuta_revision WHERE id=1 FOR UPDATE").Scan(&pid); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	calls := 0
	go func() {
		result <- s.updateActive(func(st *State) error {
			calls++
			if st.Workers["peer"].ID != "peer" {
				return errors.New("stale snapshot")
			}
			st.Workers["local"] = Worker{ID: "local"}
			return nil
		})
	}()
	for deadline := time.Now().Add(3 * time.Second); ; {
		var waiting bool
		if err = db.QueryRow("SELECT EXISTS (SELECT FROM pg_stat_activity WHERE $1::int=ANY(pg_blocking_pids(pid)))", pid).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("writer did not reach revision fence")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, err = tx.Exec(`INSERT INTO batuta_record(bucket,record_key,payload) VALUES('workers','peer','{"id":"peer"}');
 UPDATE batuta_revision SET revision=revision+1 WHERE id=1`); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err = <-result; err != nil {
		t.Fatal(err)
	}
	metrics := revisionScrape(t, s)
	if !strings.Contains(metrics, `batuta_revision_reloads_total{mode="update",operation="TestPostgresRevisionChangeDuringPreparation",scope="active"} 1`) || !strings.Contains(metrics, `phase="reload"`) {
		t.Fatal("missing revision reload")
	}
	if calls != 1 || len(s.state.Workers) != 2 {
		t.Fatalf("calls=%d workers=%d", calls, len(s.state.Workers))
	}
}

func TestPostgresIndependentStartsShareDispatcherFence(t *testing.T) {
	db, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	a := &api{s, testAdmin, testWorker}
	call(t, a.router(), "PUT", "/api/workflows/simple/1", testAdmin, `{"steps":[{"id":"a","type":"SET","input":{"ok":true}}]}`, 201)
	if _, err = db.Exec(`INSERT INTO batuta_record(bucket,record_key,payload)
 SELECT 'audit', i::text, jsonb_build_object('id',i::text,'at','2020-01-01T00:00:00Z')
 FROM generate_series(1,$1::int-(SELECT entries FROM batuta_audit_size WHERE id=1)) i`, maxAuditEntries); err != nil {
		t.Fatal(err)
	}
	dispatcher, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer dispatcher.Rollback()
	if _, err = dispatcher.Exec("SELECT revision FROM batuta_revision WHERE id=1 FOR KEY SHARE"); err != nil {
		t.Fatal(err)
	}
	actor := principal{Role: "admin"}
	r, _, err := a.startWorkflow(actor, "simple", 1, "once", startRequest{})
	if err != nil || r.Status != "COMPLETED" {
		t.Fatalf("native start %v %v", r, err)
	}
	replay, status, err := a.startWorkflow(actor, "simple", 1, "once", startRequest{})
	if err != nil || status != 200 || replay.ID != r.ID {
		t.Fatalf("replay %d %v", status, err)
	}
	c, err := a.compatibleStart(actor, compatibleStartRequest{Name: "simple"})
	if err != nil || c.Status != "COMPLETED" || c.ID == r.ID {
		t.Fatalf("compatible start %v %v", c, err)
	}
	wantEntries := maxAuditEntries
	if s.pg.granular && s.pg.batchedAudit {
		if err := s.compactAudit(t.Context()); err != nil {
			t.Fatal(err)
		}
		wantEntries -= 2
	}
	var entries, starts, total int
	if err = db.QueryRow(`SELECT (SELECT entries FROM batuta_audit_size), count(*) FILTER (WHERE payload->>'action'='run.start'),count(*) FROM batuta_record WHERE bucket='audit'`).Scan(&entries, &starts, &total); err != nil || entries != wantEntries || total != maxAuditEntries || starts != 2 {
		t.Fatalf("audit count %d/%d starts=%d err=%v", entries, total, starts, err)
	}
}

func TestPostgresTickPreservesUnloadedHistory(t *testing.T) {
	_, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	now := time.Now().UTC()
	if err = s.updateActive(func(st *State) error {
		st.Workers["worker"] = Worker{ID: "worker"}
		st.ScheduleExecutions["old"] = ScheduleExecution{ID: "old"}
		st.Schedules["due"] = Schedule{Name: "due", Cron: "* * * * *", Timezone: "UTC", Enabled: true, Next: &now, Workflow: "missing"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = s.tickIfDue(now); err != nil {
		t.Fatal(err)
	}
	if !s.pg.executionOnly || len(s.state.Workers) > 0 {
		t.Fatal("tick kept presence")
	}
	if _, err = s.readActive(func(st *State) any {
		if len(st.ScheduleExecutions) != 2 || st.ScheduleExecutions["old"].ID != "old" || st.Workers["worker"].ID != "worker" {
			t.Error("tick lost worker or schedule history")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestPostgresIndependentAuditFailureRollsBackRun(t *testing.T) {
	db, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	a := &api{s, testAdmin, testWorker}
	call(t, a.router(), "PUT", "/api/workflows/work/1", testAdmin, `{"steps":[{"id":"one","type":"WORKER","queue":"work"}]}`, 201)
	rev := s.pg.revision
	if _, err = db.Exec(`ALTER TABLE batuta_record ADD CONSTRAINT reject_starts CHECK(bucket!='audit' OR payload->>'action'!='run.start')`); err != nil {
		t.Fatal(err)
	}
	if _, _, err = a.startWorkflow(principal{Role: "admin"}, "work", 1, "test", startRequest{}); err == nil {
		t.Fatal("failed audit accepted")
	}
	var revision int64
	var rows int
	if err = db.QueryRow(`SELECT revision, (SELECT count(*) FROM batuta_record WHERE bucket IN ('runs','idempotency'))+
 (SELECT count(*) FROM batuta_active_run)+(SELECT count(*) FROM batuta_worker_queue) FROM batuta_revision WHERE id=1`).Scan(&revision, &rows); err != nil || rows != 0 || revision != rev {
		t.Fatalf("failed start left rows=%d revision=%d want %d err=%v", rows, revision, rev, err)
	}
}

func TestPostgresConductorHonorsAdmissionOnIndependentSteps(t *testing.T) {
	_, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	a := &api{s, testAdmin, testWorker}
	call(t, a.router(), "PUT", "/api/workflows/work/1", testAdmin, `{"steps":[{"id":"one","type":"WORKER","queue":"work"}]}`, 201)
	call(t, a.router(), "PUT", "/api/workflows/work/concurrency", testAdmin, `{"limit":1}`, 200)
	for _, want := range []string{"RUNNING", "QUEUED"} {
		r, err := a.compatibleStart(principal{Role: "admin"}, compatibleStartRequest{Name: "work"})
		if err != nil || r.Status != want {
			t.Fatalf("want %s got %v %v", want, r, err)
		}
	}
}

func TestPostgresConcurrentFreshStartAndReplay(t *testing.T) {
	db, dsn := notificationDB(t)
	open := func() *api {
		s, err := openPostgres(dsn, "")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.close() })
		return &api{s, testAdmin, testWorker}
	}
	a, b := open(), open()
	call(t, a.router(), "PUT", "/api/workflows/ship/1", testAdmin, `{"steps":[{"id":"dispatch","type":"WORKER","queue":"jobs"}]}`, 201)
	type result struct {
		run    *Run
		status int
		err    error
	}
	out := make(chan result, 12)
	actor := principal{Role: "admin"}
	request := startRequest{Input: Object{"item": "test"}}
	for i := range cap(out) {
		go func() {
			run, status, err := []*api{a, b}[i%2].startWorkflow(actor, "ship", 1, "same", request)
			out <- result{run, status, err}
		}()
	}
	id := ""
	created := 0
	for range cap(out) {
		r := <-out
		if r.err != nil {
			t.Fatal(r.err)
		}
		if id == "" {
			id = r.run.ID
		}
		if id != r.run.ID || r.status != 200 && r.status != 201 {
			t.Fatalf("unexpected replay %q %d", r.run.ID, r.status)
		}
		if r.status == 201 {
			created++
		}
	}
	if created != 1 {
		t.Fatalf("got %d creations", created)
	}
	if _, _, err := b.startWorkflow(actor, "ship", 1, "same", startRequest{Input: Object{"item": "other"}}); err == nil {
		t.Fatal("accepted conflicting input")
	}
	var records int
	err := db.QueryRow(`SELECT
 (SELECT count(*) FROM batuta_record WHERE bucket='runs' AND record_key=$1 AND run_created_at=(payload->>'createdAt')::timestamptz)+
 (SELECT count(*) FROM batuta_record WHERE bucket='idempotency' AND payload#>>'{}'=$1)+
 (SELECT count(*) FROM batuta_record WHERE bucket='audit' AND payload->>'action'='run.start' AND payload->>'runId'=$1)+
 (SELECT count(*) FROM batuta_worker_queue WHERE run_id=$1)+
 (SELECT count(*) FROM batuta_active_run WHERE record_key=$1)`, id).Scan(&records)
	if err != nil || records != 5 {
		t.Fatalf("expected one run, key, audit, queued task and active record, got %d: %v", records, err)
	}
}
