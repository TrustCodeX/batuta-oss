package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/url"
	"os"
	"testing"
	"time"
)

func TestPostgresQueueBackfillsAndSkipsLockedRuns(t *testing.T) {
	dsn := os.Getenv("BATUTA_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("BATUTA_TEST_DATABASE_URL not set")
	}
	connection, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	schema := "batuta_queue_" + newID()
	if _, err := db.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP SCHEMA " + schema + " CASCADE")
	params := connection.Query()
	params.Set("search_path", schema)
	connection.RawQuery = params.Encode()
	dsn = connection.String()
	legacy, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	if _, err := legacy.Exec(postgresDDL); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	old := emptyState()
	makeRun := func(s *State, steps []Step, priority int) *Run {
		run := s.start(Definition{Name: "warehouse", Version: 1, Steps: steps}, nil, "", "", "", now)
		run.Priority = priority
		s.advance(run, now)
		return run
	}
	steps := []Step{{ID: "reserve", Type: "WORKER", Queue: "stock", Domain: "west", Timeout: 120}}
	high := makeRun(&old, steps, 9)
	low := makeRun(&old, steps, 1)
	for _, run := range []*Run{high, low} {
		raw, err := json.Marshal(run)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := legacy.Exec(`INSERT INTO batuta_record (bucket, record_key, payload, run_created_at)
			VALUES ('runs', $1, $2::jsonb, $3)`, run.ID, raw, run.Created); err != nil {
			t.Fatal(err)
		}
	}

	left, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer left.close()
	right, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer right.close()
	a, b := &api{left, testAdmin, testWorker}, &api{right, testAdmin, testWorker}
	ctx := context.Background()
	tx, err := legacy.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`SELECT 1 FROM batuta_record WHERE bucket='runs' AND record_key=$1 FOR UPDATE`, high.ID); err != nil {
		t.Fatal(err)
	}
	claims, err := a.waitForClaims(ctx, "stock", "west", "left", 1, false, 0)
	if err != nil || len(claims) != 1 || claims[0].RunID != low.ID {
		t.Fatalf("SKIP LOCKED should reserve the lower-priority unlocked row: %+v %v", claims, err)
	}
	lease := claims[0].Task
	if lease.Lease == "" || lease.Status != "RUNNING" || lease.Worker != "left" ||
		lease.Deadline == nil || lease.LeaseUntil == nil {
		t.Fatalf("invalid lease: %+v", lease)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	claims, err = b.waitForClaims(ctx, "stock", "west", "right", 2, false, 0)
	if err != nil || len(claims) != 1 || claims[0].RunID != high.ID {
		t.Fatalf("second replica should reserve only the remaining row: %+v %v", claims, err)
	}
	call(t, b.router(), "POST", "/api/worker/tasks/"+lease.ID+"/heartbeat", testWorker, `{"lease":"incorrect"}`, 409)
	call(t, b.router(), "POST", "/api/worker/tasks/"+lease.ID+"/heartbeat", testWorker, `{"lease":"`+lease.Lease+`"}`, 204)
	call(t, b.router(), "POST", "/api/worker/tasks/"+lease.ID+"/logs", testWorker, `{"lease":"`+lease.Lease+`","message":"running"}`, 204)
	call(t, b.router(), "POST", "/api/worker/tasks/"+lease.ID+"/complete", testWorker, `{"lease":"`+lease.Lease+`","output":{"ok":true}}`, 204)
	finished, err := left.postgresRun(ctx, low.ID)
	if err != nil || finished == nil || finished.Status != "COMPLETED" || len(last(finished, "reserve").Logs) != 1 {
		t.Fatalf("completion from the other replica was not persisted: %+v %v", finished, err)
	}

	var retryID string
	if err := left.updateActive(func(s *State) error {
		retry := makeRun(s, []Step{{ID: "reserve", Type: "WORKER", Queue: "retry", Retries: 1}}, 0)
		retryID = retry.ID
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	claims, err = a.waitForClaims(ctx, "retry", "", "left", 1, false, 0)
	if err != nil || len(claims) != 1 {
		t.Fatalf("initial retry lease: %+v %v", claims, err)
	}
	expired := claims[0].Task
	if err := right.updateActive(func(s *State) error {
		last(s.Runs[retryID], "reserve").LeaseUntil = newTime(now.Add(-time.Second))
		s.tick(time.Now().UTC())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	claims, err = b.waitForClaims(ctx, "retry", "", "right", 1, false, 0)
	if err != nil || len(claims) != 1 || claims[0].Task.Attempt != 2 || claims[0].Task.Lease == expired.Lease {
		t.Fatalf("expired lease should produce a newly indexed attempt: %+v %v", claims, err)
	}
	call(t, b.router(), "POST", "/api/worker/tasks/"+expired.ID+"/complete", testWorker, `{"lease":"`+expired.Lease+`"}`, 409)

	if err := left.updateActive(func(s *State) error {
		s.TaskDefinitions["limited"] = taskDefinition{Name: "limited", Concurrent: 1}
		for _, domain := range []string{"east", "west"} {
			makeRun(s, []Step{{ID: "reserve", Type: "WORKER", Queue: "limited", Domain: domain}}, 0)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	claims, err = a.waitForClaims(ctx, "limited", "east", "left", 1, false, 0)
	if err != nil || len(claims) != 1 {
		t.Fatalf("initial limited lease: %+v %v", claims, err)
	}
	claims, err = b.waitForClaims(ctx, "limited", "west", "right", 1, false, 0)
	if err != nil || len(claims) != 0 {
		t.Fatalf("queue concurrency must be preserved across domains: %+v %v", claims, err)
	}

	var pausedID string
	caller := workerAuthorization{ID: newID(), Digest: "test-digest"}
	session := context.WithValue(ctx, principalContextKey{}, principal{Role: "worker", Worker: caller})
	if err := left.updateActive(func(s *State) error {
		paused := makeRun(s, []Step{{ID: "review", Type: "AGENT", Queue: "agents", Domain: "west"}}, 0)
		pausedID = paused.ID
		s.PausedQueues["agents@west"] = queuePause{At: now}
		s.WorkerCredentials = map[string]workerCredential{caller.ID: {
			workerCredentialInfo: workerCredentialInfo{ID: caller.ID, ExpiresAt: now.Add(time.Hour),
				Grants: []workerQueueGrant{{Queue: "agents", Domain: "west"}}},
			Digest: caller.Digest,
		}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	claims, err = a.waitForClaims(session, "agents", "west", "left", 1, false, 0)
	if err != nil || len(claims) != 0 {
		t.Fatalf("paused queue handed out a lease: %+v %v", claims, err)
	}
	if err := right.updateActive(func(s *State) error {
		delete(s.PausedQueues, "agents@west")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	claims, err = a.waitForClaims(ctx, "agents", "west", "left", 1, false, 0)
	if err != nil || len(claims) != 0 {
		t.Fatalf("shared worker token claimed an AGENT task: %+v %v", claims, err)
	}
	claims, err = a.waitForClaims(session, "agents", "west", "left", 1, false, 0)
	if err != nil || len(claims) != 1 || claims[0].RunID != pausedID || claims[0].Task.CredentialID != caller.ID {
		t.Fatalf("scoped credential did not own the lease: %+v %v", claims, err)
	}

}
