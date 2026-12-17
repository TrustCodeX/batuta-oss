package main

import (
	"errors"
	"testing"
	"time"
)

func TestPostgresActiveAuditRetention(t *testing.T) {
	db, dsn := notificationDB(t)
	// Seed an already full log with a timestamp tie at the eviction boundary.
	_, err := db.Exec(`INSERT INTO batuta_record(bucket,record_key,payload)
 SELECT 'audit', i::text, jsonb_build_object('id',i::text,'at',
   CASE WHEN i=0 THEN '2026-01-01T00:00:00.000000001Z' ELSE '2026-01-01T00:00:00Z' END)
 FROM generate_series(0,$1::int - 1) AS i`, maxAuditEntries)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer writer.close()
	reader, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.close()
	appendPair := func(s *State) error {
		if len(s.Audit) != 0 {
			t.Fatal("active scheduler loaded audit history")
		}
		for _, action := range []string{"task.agent-decision", "task.decision-join"} {
			s.appendAudit(AuditEntry{RunID: "fresh", Action: action}, time.Now().UTC())
		}
		return nil
	}
	abort := errors.New("rollback")
	if err := writer.updateActive(func(s *State) error { appendPair(s); return abort }); !errors.Is(err, abort) {
		t.Fatal(err)
	}
	snapshot, err := reader.postgresSnapshot()
	if err != nil || len(snapshot.Audit) != maxAuditEntries || snapshot.Audit["1"].ID != "1" {
		t.Fatalf("audit changed after abort: %v", err)
	}
	if err := writer.updateActive(appendPair); err != nil {
		t.Fatal(err)
	}
	if len(writer.state.Audit) != 0 {
		t.Fatal("writer cached audit history")
	}
	h := (&api{reader, testAdmin, testWorker}).router()
	audit := parse[struct{ Items []AuditEntry }](t, call(t, h, "GET", "/api/audit?runId=fresh", testAdmin, "", 200))
	if len(audit.Items) != 2 {
		t.Fatalf("missing entries: %+v", audit)
	}
	if err := reader.updateActive(func(s *State) error {
		if len(s.Audit) != 0 {
			t.Fatal("reader cached audit history")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	snapshot, err = reader.postgresSnapshot()
	if err != nil || len(snapshot.Audit) != maxAuditEntries || snapshot.Audit["1"].ID != "" || snapshot.Audit["10"].ID != "" ||
		snapshot.Audit["0"].ID != "0" || snapshot.Audit["100"].ID != "100" {
		t.Fatalf("incorrect retention: %d %v", len(snapshot.Audit), err)
	}
}

func TestPostgresActiveProjectionKeepsOnlyRequiredChildren(t *testing.T) {
	db, dsn := notificationDB(t)
	_, err := db.Exec(`INSERT INTO batuta_record(bucket,record_key,payload)
 VALUES ('runs','parent','{"id":"parent","status":"RUNNING"}'),
 ('runs','finished','{"id":"finished","status":"COMPLETED"}'),
 ('runs','child','{"id":"child","parentId":"parent","status":"COMPLETED"}'),
 ('runs','nested','{"id":"nested","parentId":"child","status":"FAILED"}'),
 ('runs','running','{"id":"running","parentId":"parent","status":"RUNNING"}')`)
	if err != nil {
		t.Fatal(err)
	}
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	runs := s.state.Runs
	if len(runs) != 3 || runs["parent"] == nil || runs["child"] == nil || runs["running"] == nil {
		t.Fatalf("unexpected projection: %v", runs)
	}
}

func TestPostgresExecutionRestoresWorkerPresence(t *testing.T) {
	_, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	worker := Worker{ID: "worker", Queue: "work", Seen: time.Now().UTC()}
	if err := s.updateActive(func(state *State) error {
		state.Workers["work/worker"] = worker
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, read := range []bool{true, false} {
		if err := s.updateExecution(func(state *State) error {
			if len(state.Workers) != 0 {
				t.Fatal("execution loaded presence")
			}
			state.appendAudit(AuditEntry{Action: "run.start"}, time.Now().UTC())
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		revision := s.pg.revision
		check := func(state *State) error {
			if state.Workers["work/worker"] != worker {
				return errors.New("lost worker presence")
			}
			return nil
		}
		if read {
			var checkErr error
			_, err = s.readActive(func(state *State) any { checkErr = check(state); return true })
			err = errors.Join(err, checkErr)
		} else {
			err = s.updateActive(check)
		}
		if err != nil || s.pg.revision != revision {
			t.Fatalf("restoring presence (read=%t): %v, revision %d -> %d", read, err, revision, s.pg.revision)
		}
	}
}
