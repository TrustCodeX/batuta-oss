package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func revisionScrape(t *testing.T, s *Store) string {
	t.Helper()
	w := httptest.NewRecorder()
	newRequestMetrics(s).scrape.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	return w.Body.String()
}

func TestPostgresRevisionMetrics(t *testing.T) {
	t.Setenv("BATUTA_GRANULAR_RUNS", "false")
	_, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	h := (&api{s, testAdmin, testWorker}).router()
	call(t, h, "PUT", "/api/workflows/private-name/1", testAdmin, `{"steps":[{"id":"w","type":"WORKER","queue":"private-queue"}]}`, 201)
	run := parse[Run](t, call(t, h, "POST", "/api/workflows/private-name/1/start", testAdmin, `{}`, 201))
	batch := parse[[]Object](t, call(t, h, "GET", "/api/tasks/poll/batch/private-queue?workerid=private-worker&count=1&timeout=0", testWorker, "", 200))
	if len(batch) != 1 {
		t.Fatal("expected one claim")
	}
	id := batch[0]["taskId"].(string)
	call(t, h, "POST", "/api/tasks/"+id+"/log?workerid=private-worker", testWorker, "private-message", 204)
	body, _ := json.Marshal(Object{"taskId": id, "workflowInstanceId": run.ID, "workerId": "private-worker", "status": "COMPLETED"})
	call(t, h, "POST", "/api/tasks", testWorker, string(body), 200)
	call(t, h, "POST", "/api/tasks", testWorker, `{}`, 404)
	cred := parse[issuedWorkerCredential](t, call(t, h, "POST", "/api/worker-credentials", testAdmin, `{"name":"private-worker","grants":[{"queue":"notify"}]}`, 201))
	for i := 0; i < 2; i++ {
		call(t, h, "POST", "/api/worker/extension", cred.Token, `{"op":"register","manifest":{"name":"private-extension","id":"chat","version":"1.0.0","actions":[{"id":"ask","type":"HUMAN","label":"Ask","queue":"notify"}]}}`, 200)
	}
	s.retentionDir = t.TempDir()
	if _, err = s.pruneRuns(time.Now().UTC().Add(time.Hour), time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	text := revisionScrape(t, s)
	for _, want := range []string{
		`mode="key_share",operation="(*api).conductorLogs",outcome="committed",scope="conductor_log"} 1`,
		`operation="(*api).conductorUpdate",outcome="rolled_back",scope="conductor_update"} 1`,
		`mode="key_share",operation="queue_claim",outcome="committed",scope="queue"} 1`,
		`operation="(*api).startWorkflow",outcome="committed",scope="start"} 1`,
		`operation="extension_register",outcome="committed",scope="active"} 1`,
		`operation="(*api).extension",outcome="committed",scope="extension_register"} 1`,
		`operation="retention",outcome="committed",scope="retention"} 1`,
		`phase="callback"`, `phase="persist"`, `phase="prepare"`, `phase="hold"`, `phase="publish"`, `phase="wait"`, `phase="finalize"`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %s", want)
		}
	}
	for _, l := range strings.Split(text, "\n") {
		if strings.HasPrefix(l, "batuta_revision_") && (strings.Contains(l, "private-") || strings.Contains(l, id) || strings.Contains(l, run.ID)) {
			t.Fatal("request data in revision labels")
		}
	}
}

// Drive the threshold with a synthetic timeline so the test does not depend
// on scheduler jitter. The wait and the hold must stay separate.
func TestRevisionSlowLog(t *testing.T) {
	var buf bytes.Buffer
	original := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(original)
	m := newRevisionMetrics()
	start := time.Now()
	for _, tt := range []struct {
		wait, hold int
		slow       bool
	}{
		{60, 60, false}, {100, 4, true}, {2, 100, true},
	} {
		buf.Reset()
		acquired := start.Add(time.Duration(tt.wait) * time.Millisecond)
		trace := revisionTrace{metrics: m, caller: "example.func1", pid: 42, mode: "update", scope: "full",
			started: start, requested: start, acquired: acquired, finished: acquired.Add(time.Duration(tt.hold) * time.Millisecond),
			finalize: time.Millisecond, outcome: "committed"}
		trace.finish()
		want := fmt.Sprintf("pid=42 outcome=committed prepare=0s wait=%dms hold=%dms", tt.wait, tt.hold)
		if tt.slow && !strings.Contains(buf.String(), want) || !tt.slow && buf.Len() != 0 {
			t.Fatalf("unexpected log for %+v: %s", tt, buf.String())
		}
	}
}

func TestPostgresRevisionAbortBeforeLock(t *testing.T) {
	db, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	trace := s.pg.revisionMetrics.trace(tx, "blocked", "queue")
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.Exec("SET LOCAL lock_timeout='30ms'"); err != nil {
		t.Fatal(err)
	}
	blocker, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback()
	if _, err = blocker.Exec("SELECT revision FROM batuta_revision WHERE id=1 FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	if _, err = trace.lock(t.Context(), true); err == nil {
		t.Fatal("expected lock timeout")
	}
	trace.finish()
	text := revisionScrape(t, s)
	if !strings.Contains(text, `operation="blocked",phase="wait"`) || strings.Contains(text, `operation="blocked",phase="hold"`) {
		t.Error("failed acquisition counted as a hold or missing wait")
	}
}

func TestPostgresRevisionFallback(t *testing.T) {
	t.Setenv("BATUTA_GRANULAR_RUNS", "false")
	_, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	h := (&api{s, testAdmin, testWorker}).router()
	call(t, h, "PUT", "/api/workflows/gated/1", testAdmin, `{"steps":[{"id":"work","type":"WORKER","queue":"gated"},{"id":"review","type":"HUMAN","after":["work"]}]}`, 201)
	run := parse[Run](t, call(t, h, "POST", "/api/workflows/gated/1/start", testAdmin, `{}`, 201))
	task := parse[Object](t, call(t, h, "GET", "/api/tasks/poll/gated?workerid=test&timeout=0", testWorker, "", 200))
	body, _ := json.Marshal(Object{"taskId": task["taskId"], "workflowInstanceId": run.ID, "workerId": "test", "status": "COMPLETED"})
	call(t, h, "POST", "/api/tasks", testWorker, string(body), 200)
	call(t, h, "POST", "/api/tasks", testWorker, `{}`, 404)
	text := revisionScrape(t, s)
	for _, want := range []string{
		`mode="key_share",operation="(*api).conductorUpdate",outcome="fallback",scope="conductor_update"} 1`,
		`mode="update",operation="(*api).conductorUpdate",outcome="committed",scope="execution"} 1`,
		`mode="key_share",operation="(*api).conductorUpdate",outcome="rolled_back",scope="conductor_update"} 1`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %s", want)
		}
	}
}

func TestTransactionScrapeWithoutHistory(t *testing.T) {
	_, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	a := &api{s, testAdmin, testWorker}
	router := a.router()
	call(t, router, "PUT", "/api/workflows/simple/1", testAdmin, `{"steps":[{"id":"work","type":"WORKER","queue":"job"}]}`, 201)
	call(t, router, "POST", "/api/workflows/simple/1/start", testAdmin, "{}", 201)
	s.close()
	for _, authorized := range []bool{false, true} {
		req := httptest.NewRequest("GET", "/metrics?scope=transactions", nil)
		if authorized {
			req.Header.Set("Authorization", "Bearer "+testAdmin)
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		if !authorized {
			if w.Code != 401 {
				t.Fatalf("unauthorized status %d", w.Code)
			}
			continue
		}
		if w.Code != 200 || !strings.Contains(w.Body.String(), `phase="commit",scope="start"} 1`) {
			t.Fatalf("commit scrape status %d, expected a successful start commit", w.Code)
		}
	}
}
