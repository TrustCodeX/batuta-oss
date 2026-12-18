package main

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestConcurrentKeyedWorkerStarts(t *testing.T) {
	db, dsn := notificationDB(t)
	var replicas []*api
	for range 2 {
		store, err := openPostgres(dsn, "")
		if err != nil {
			t.Fatal(err)
		}
		defer store.close()
		replicas = append(replicas, &api{store, testAdmin, testWorker})
	}
	call(t, replicas[0].router(), "PUT", "/api/workflows/work/1", testAdmin, `{"steps":[{"id":"one","type":"WORKER","queue":"x"},{"id":"two","type":"WORKER","queue":"y","after":["one"]}]}`, 201)
	actor := principal{Role: "admin"}
	req := startRequest{Input: Object{"order": "A"}}
	var wg sync.WaitGroup
	type response struct {
		run    *Run
		status int
		err    error
	}
	results := make([]response, 12)
	for i := range results {
		wg.Go(func() {
			r := &results[i]
			r.run, r.status, r.err = replicas[i%2].startWorkflow(actor, "work", 1, "shared", req)
		})
	}
	wg.Wait()
	created := 0
	for _, r := range results {
		if r.err != nil || r.run == nil || r.run.ID != results[0].run.ID {
			t.Fatalf("unexpected replay: %+v", r)
		}
		switch r.status {
		case 201:
			created++
		case 200:
		default:
			t.Fatal(r.status)
		}
	}
	if created != 1 {
		t.Fatalf("%d starts", created)
	}
	_, _, err := replicas[1].startWorkflow(actor, "work", 1, "shared", startRequest{Input: Object{"order": "B"}})
	var conflict apiError
	if !errors.As(err, &conflict) || conflict.status != 409 {
		t.Fatalf("want conflict, got %v", err)
	}
	for i, q := range []string{"x", "y"} {
		h := replicas[i].router()
		claim := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/"+q, testWorker, `{"workerId":"worker"}`, 200))
		call(t, replicas[1-i].router(), "POST", "/api/worker/tasks/"+claim.Task.ID+"/complete", testWorker, `{"lease":"`+claim.Task.Lease+`","output":{}}`, 204)
	}
	run, status, err := replicas[0].startWorkflow(actor, "work", 1, "shared", req)
	if err != nil || status != 200 || run.ID != results[0].run.ID || run.Status != "COMPLETED" {
		t.Fatalf("terminal replay: %+v %d %v", run, status, err)
	}
	var active, starts, drift int
	err = db.QueryRow(`SELECT (SELECT count(*) FROM batuta_active_run),
 (SELECT count(*) FROM batuta_record WHERE bucket='audit' AND payload->>'action'='run.start'),
 entries-(SELECT count(*) FROM batuta_record WHERE bucket='audit' AND NOT audit_batched) FROM batuta_audit_size`).Scan(&active, &starts, &drift)
	if err != nil || active != 0 || starts != 1 || drift != 0 {
		t.Fatalf("active=%d starts=%d drift=%d err=%v", active, starts, drift, err)
	}
}

func TestActiveBackfillAndRollback(t *testing.T) {
	db, dsn := notificationDB(t)
	_, err := db.Exec(`DROP TRIGGER batuta_sync_active ON batuta_record;
 DROP TABLE batuta_active_run,batuta_audit_size;
 INSERT INTO batuta_record(bucket,record_key,payload) VALUES
 ('runs','old','{"id":"old","status":"RUNNING"}'),
 ('runs','closed','{"id":"closed","status":"COMPLETED"}'),
 ('audit','event','{"id":"event","at":"2026-01-01T00:00:00Z"}')`)
	if err != nil {
		t.Fatal(err)
	}
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	if len(s.state.Runs) != 1 || s.state.Runs["old"] == nil {
		t.Fatal("missing active run on upgrade")
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.Exec("DELETE FROM batuta_record"); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err = s.updateActive(func(st *State) error {
		st.appendAudit(AuditEntry{Action: "test"}, time.Now().UTC())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var active, count int
	if err = db.QueryRow("SELECT (SELECT count(*) FROM batuta_active_run),entries FROM batuta_audit_size").Scan(&active, &count); err != nil || active != 1 || count != 2 {
		t.Fatalf("%d %d %v", active, count, err)
	}
}
