package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPostgresConductorTaskIsolation(t *testing.T) {
	db, dsn := notificationDB(t)
	open := func() http.Handler {
		s, err := openPostgres(dsn, "")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.close() })
		return (&api{s, testAdmin, testWorker}).router()
	}
	left, right := open(), open()
	call(t, left, "PUT", "/api/workflows/demo/1", testAdmin, `{"steps":[{"id":"job","type":"WORKER","queue":"demo"}]}`, 201)
	r := parse[Run](t, call(t, left, "POST", "/api/workflows/demo/1/start", testAdmin, "{}", 201))
	task := parse[Object](t, call(t, right, "GET", "/api/tasks/poll/demo?workerid=test&timeout=0", testWorker, "", 200))
	id := task["taskId"].(string)
	path := "/api/tasks/" + id
	if !parse[bool](t, call(t, left, "POST", path+"/ack?workerid=test", testWorker, "", 200)) {
		t.Fatal("lease missing")
	}
	blocker, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback()
	if _, err = blocker.Exec("SELECT revision FROM batuta_revision WHERE id=1 FOR KEY SHARE"); err != nil {
		t.Fatal(err)
	}
	call(t, left, "POST", path+"/log?workerid=other", testWorker, "bad", 403)
	// Both replicas must append to the locked canonical row without losing
	// each other's writes, while an unrelated dispatcher holds KEY SHARE.
	codes := make(chan int, 8)
	for i := 0; i < cap(codes); i++ {
		h := []http.Handler{left, right}[i%2]
		go func() {
			req := httptest.NewRequest("POST", path+"/log?workerid=test", strings.NewReader("ok"))
			req.Header.Set("Authorization", "Bearer "+testWorker)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			codes <- w.Code
		}()
	}
	for i := 0; i < cap(codes); i++ {
		if status := <-codes; status != 204 {
			t.Errorf("append status %d", status)
		}
	}
	update := func(run, worker string) string {
		return fmt.Sprintf(`{"workflowInstanceId":%q,"taskId":%q,"workerId":%q,"status":"COMPLETED"}`, run, id, worker)
	}
	call(t, left, "POST", "/api/tasks", testWorker, update("unknown", "test"), 404)
	call(t, left, "POST", "/api/tasks", testWorker, update(r.ID, "wrong"), 409)
	call(t, right, "POST", "/api/tasks", testWorker, update(r.ID, "test"), 200)
	call(t, left, "POST", "/api/tasks", testWorker, update(r.ID, "test"), 409)
	call(t, left, "POST", path+"/log?workerid=test", testWorker, "bad", 403)
	call(t, left, "POST", path+"/log", testAdmin, "admin", 204)
	logs := parse[[]Object](t, call(t, right, "GET", path+"/log", testAdmin, "", 200))
	if len(logs) != 9 || logs[8]["log"] != "admin" {
		t.Fatal(logs)
	}
	if parse[Object](t, call(t, right, "GET", path, testAdmin, "", 200))["status"] != "COMPLETED" {
		t.Fatal("missing historical task")
	}
	if parse[bool](t, call(t, right, "POST", path+"/ack?workerid=test", testWorker, "", 200)) {
		t.Fatal("stale lease")
	}
	call(t, right, "GET", "/api/tasks/unknown/log", testAdmin, "", 404)
}

func TestPostgresConductorDependentTask(t *testing.T) {
	_, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	h := (&api{s, testAdmin, testWorker}).router()
	call(t, h, "PUT", "/api/workflows/mixed/1", testAdmin, `{"steps":[{"id":"gate","type":"HUMAN"},{"id":"job","type":"WORKER","queue":"q","after":["gate"]}]}`, 201)
	r := parse[Run](t, call(t, h, "POST", "/api/workflows/mixed/1/start", testAdmin, "{}", 201))
	body := fmt.Sprintf(`{"workflowInstanceId":%q,"taskId":%q,"status":"COMPLETED"}`, r.ID, r.Tasks["gate"][0].ID)
	call(t, h, "POST", "/api/tasks", testAdmin, body, 200)
	call(t, h, "GET", "/api/tasks/poll/q?workerid=test&timeout=0", testWorker, "", 200)
	if !strings.Contains(revisionScrape(t, s), `operation="(*api).conductorUpdate",outcome="committed",scope="execution"`) {
		t.Fatal("dependent workflow needs execution snapshot")
	}
}

func TestPostgresRevisionPreparationError(t *testing.T) {
	_, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	if _, err = s.pg.db.Exec(`INSERT INTO batuta_record(bucket,record_key,payload) VALUES ('workers','broken','"invalid"')`); err != nil {
		t.Fatal(err)
	}
	if err = s.update(func(*State) error { return nil }); err == nil {
		t.Fatal("expected decode failure")
	}
	if _, err = s.pg.db.Exec(`DELETE FROM batuta_record WHERE bucket='workers' AND record_key='broken'`); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(revisionScrape(t, s), `mode="none",operation="TestPostgresRevisionPreparationError",outcome="prepare_error",scope="full"`) {
		t.Fatal("missing preparation error")
	}
}
