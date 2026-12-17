package main

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestPostgresPresenceWithoutRevision(t *testing.T) {
	db, dsn := notificationDB(t)
	open := func() *Store {
		s, err := openPostgres(dsn, "")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.close() })
		return s
	}
	a, b := open(), open()
	left, right := (&api{a, testAdmin, testWorker}).router(), (&api{b, testAdmin, testWorker}).router()
	cred := parse[issuedWorkerCredential](t, call(t, left, "POST", "/api/worker-credentials", testAdmin, `{"name":"west","grants":[{"queue":"demo","domain":"west"}]}`, 201))
	revision := func() int64 {
		var n int64
		if err := db.QueryRow("SELECT revision FROM batuta_revision WHERE id=1").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := revision()
	call(t, right, "GET", "/api/workers", testAdmin, "", 200)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.Exec("SELECT revision FROM batuta_revision WHERE id=1 FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	body := `{"workerId":"one","domain":"west"}`
	call(t, left, "POST", "/api/worker/poll/demo", cred.Token, body, 204)
	call(t, right, "POST", "/api/worker/poll/demo", cred.Token, body, 204)
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if n := revision(); n != before {
		t.Fatalf("poll advanced revision %d to %d", before, n)
	}
	for _, path := range []string{"/api/workers", "/api/queues/demo?domain=west", "/api/tasks/queue/polldata?taskType=demo"} {
		if raw := call(t, right, "GET", path, testAdmin, "", 200); !strings.Contains(string(raw), `"one"`) {
			t.Fatalf("%s missing worker: %s", path, raw)
		}
	}
	if !strings.Contains(revisionScrape(t, b), "batuta_active_workers 1\n") {
		t.Fatal("peer metric missed worker")
	}
	if !strings.Contains(revisionScrape(t, a), "batuta_worker_presence_seconds_count 1\n") {
		t.Fatal("missing renewal observation")
	}
	if _, err = db.Exec(`UPDATE batuta_record SET payload=jsonb_set(payload,'{seenAt}','"2020-01-01T00:00:00Z"') WHERE bucket='workers'`); err != nil {
		t.Fatal(err)
	}
	call(t, right, "POST", "/api/worker/poll/demo", cred.Token, body, 204)
	workers := parse[[]Worker](t, call(t, left, "GET", "/api/workers", testAdmin, "", 200))
	if len(workers) != 1 || time.Since(workers[0].Seen) > time.Minute || revision() != before {
		t.Fatal("stale renewal", workers)
	}
	p := queuePollRequest{queue: "demo", domain: "west", worker: "revoked", caller: workerAuthorization{ID: cred.ID, Digest: cookieDigest(cred.Token)}}
	probe, err := p.probe(context.Background(), db, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	call(t, left, "POST", "/api/worker-credentials/"+cred.ID+"/revoke", testAdmin, "", 204)
	if err := p.renewPresence(context.Background(), b.pg, probe.credential); err == nil {
		t.Fatal("renewed revoked credential")
	}
	if got := parse[[]Worker](t, call(t, left, "GET", "/api/workers", testAdmin, "", 200)); len(got) != 1 {
		t.Fatal(got)
	}
}

func TestPostgresPresenceConcurrentAndLimited(t *testing.T) {
	db, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	if err = s.updateActive(func(st *State) error {
		st.TaskDefinitions["limited"] = taskDefinition{Name: "limited", Concurrent: 1}
		st.PausedQueues["paused@east"] = queuePause{At: time.Now().UTC()}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	before := s.pg.revision
	a := &api{s, testAdmin, testWorker}
	// Race the same worker ID across domains. A restricted queue uses the
	// scheduler fallback, while a paused one must never hand out a lease.
	results := make(chan error, 16)
	for i := range cap(results) {
		go func() {
			queue, domain := "limited", "west"
			if i%2 == 0 {
				queue, domain = "paused", "east"
			}
			claims, err := a.waitForClaims(context.Background(), queue, domain, "duplicate", 1, false, 0)
			if len(claims) != 0 {
				t.Error("unexpected claim")
			}
			results <- err
		}()
	}
	for range cap(results) {
		if e := <-results; e != nil {
			t.Error(e)
		}
	}
	var after int64
	var count int
	if err = db.QueryRow(`SELECT revision,(SELECT count(*) FROM batuta_record WHERE bucket='workers') FROM batuta_revision WHERE id=1`).Scan(&after, &count); err != nil {
		t.Fatal(err)
	}
	if after != before || count != 2 {
		t.Fatalf("revision %d -> %d, workers %d", before, after, count)
	}
	// A snapshot writer may have cached a state without these workers.
	if err = s.updateActive(func(st *State) error { delete(st.PausedQueues, "paused@east"); return nil }); err != nil {
		t.Fatal(err)
	}
	workers := parse[[]Worker](t, call(t, a.router(), "GET", "/api/workers", testAdmin, "", 200))
	if len(workers) != 2 {
		t.Fatalf("lost presence after an unrelated update: %v", workers)
	}
}
