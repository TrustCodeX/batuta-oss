package main

import (
	"fmt"
	"testing"
	"time"
)

func TestPostgresIndependentStartAndTick(t *testing.T) {
	t.Setenv("BATUTA_GRANULAR_RUNS", "true")
	db, dsn := notificationDB(t)
	a, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer a.close()
	b, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer b.close()
	api := &api{a, testAdmin, testWorker}
	call(t, api.router(), "PUT", "/api/workflows/simple/1", testAdmin, `{"timeoutSeconds":1,"steps":[{"id":"work","type":"WORKER","queue":"job"}]}`, 201)
	if err = b.refreshPostgres(); err != nil {
		t.Fatal(err)
	}
	rev := b.pg.revision
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.Exec("SELECT revision FROM batuta_revision WHERE id=1 FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	actor := principal{Role: "admin"}
	run, status, err := api.startWorkflow(actor, "simple", 1, "same", startRequest{})
	if err != nil || status != 201 {
		t.Fatalf("start %v %d", err, status)
	}
	again, status, err := api.startWorkflow(actor, "simple", 1, "same", startRequest{})
	if err != nil || status != 200 || again.ID != run.ID {
		t.Fatalf("replay %v %d", err, status)
	}
	var n int
	if err = db.QueryRow("SELECT count(*) FROM batuta_record WHERE bucket='audit' AND payload->>'runId'=$1", run.ID).Scan(&n); err != nil || n != 1 {
		t.Fatalf("audit %d %v", n, err)
	}
	if err = b.refreshPostgres(); err != nil || b.state.Runs[run.ID] == nil || b.pg.revision != rev {
		t.Fatalf("peer missed start %v", err)
	}
	held, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer held.Rollback()
	if _, err = held.Exec("SELECT 1 FROM batuta_record WHERE bucket='runs' AND record_key=$1 FOR UPDATE", run.ID); err != nil {
		t.Fatal(err)
	}
	now := run.Created.Add(time.Minute)
	if err = b.tickIfDue(now); err != nil {
		t.Fatal(err)
	}
	if err = held.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err = b.refreshPostgres(); err != nil || b.state.Runs[run.ID] == nil {
		t.Fatal("locked run changed")
	}
	if err = b.tickIfDue(now); err != nil {
		t.Fatal(err)
	}
	if err = b.refreshPostgres(); err != nil || b.state.Runs[run.ID] != nil || b.pg.revision != rev {
		t.Fatalf("tick %v", err)
	}
	var result string
	if err = db.QueryRow("SELECT payload->>'status' FROM batuta_record WHERE bucket='runs' AND record_key=$1", run.ID).Scan(&result); err != nil || result != "TIMED_OUT" {
		t.Fatalf("status %s %v", result, err)
	}
}

func TestPostgresConcurrentAuditLimit(t *testing.T) {
	for _, mode := range []string{"true", "false"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("BATUTA_BATCHED_AUDIT", mode)
			concurrentAuditLimit(t)
		})
	}
}

func concurrentAuditLimit(t *testing.T) {
	t.Setenv("BATUTA_GRANULAR_RUNS", "true")
	db, dsn := notificationDB(t)
	a, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer a.close()
	api := &api{a, testAdmin, testWorker}
	call(t, api.router(), "PUT", "/api/workflows/simple/1", testAdmin, `{"steps":[{"id":"work","type":"WORKER","queue":"job"}]}`, 201)
	if _, err = db.Exec(`INSERT INTO batuta_record(bucket,record_key,payload)
 SELECT 'audit',i::text,jsonb_build_object('at','2001-01-01T00:00:00Z') FROM generate_series(1,$1::int) i`, maxAuditEntries-1); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 24)
	for i := 0; i < cap(results); i++ {
		go func(i int) {
			_, _, err := api.startWorkflow(principal{Role: "admin"}, "simple", 1, fmt.Sprint(i), startRequest{})
			results <- err
		}(i)
	}
	for i := 0; i < cap(results); i++ {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	if a.pg.batchedAudit {
		if err := a.compactAudit(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	var entries, count, starts int
	err = db.QueryRow(`SELECT (SELECT entries FROM batuta_audit_size),count(*),count(*) FILTER(WHERE payload->>'action'='run.start') FROM batuta_record WHERE bucket='audit'`).Scan(&entries, &count, &starts)
	want := maxAuditEntries
	if a.pg.batchedAudit {
		want -= cap(results)
	}
	if err != nil || entries != want || count != maxAuditEntries || starts != cap(results) {
		t.Fatalf("entries=%d count=%d starts=%d err=%v", entries, count, starts, err)
	}
}
