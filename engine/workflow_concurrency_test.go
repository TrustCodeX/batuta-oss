package main

import (
	"database/sql"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestWorkflowConcurrencyQueuesVersionsAndStartsTimeoutOnAdmission(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	store, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	router := (&api{store, testAdmin, testWorker}).router()
	const workflow = "/api/workflows/orders"
	call(t, router, "PUT", workflow+"/1", testAdmin, `{"steps":[{"id":"hold","type":"HUMAN"}]}`, 201)
	call(t, router, "PUT", workflow+"/2", testAdmin, `{"timeoutSeconds":1,"steps":[{"id":"hold","type":"HUMAN"}]}`, 201)
	policy := workflow + "/concurrency"
	call(t, router, "PUT", policy, testAdmin, `{}`, 400)
	call(t, router, "PUT", policy, testAdmin, `{"limit":1}`, 200)
	first := parse[Run](t, call(t, router, "POST", workflow+"/1/start", testAdmin, "{}", 201))
	call(t, router, "POST", "/api/runs/"+first.ID+"/pause", testAdmin, "", 200)
	second := parse[Run](t, call(t, router, "POST", workflow+"/2/start", testAdmin, "{}", 201))
	third := parse[Run](t, call(t, router, "POST", workflow+"/2/start", testAdmin, "{}", 201))
	for _, run := range []Run{second, third} {
		if run.Status != "QUEUED" || len(run.Tasks) != 0 || run.Admitted != nil {
			t.Fatalf("unexpected queued run: %+v", run)
		}
	}
	view := parse[concurrencyView](t, call(t, router, "GET", policy, testAdmin, "", 200))
	if view.Active != 1 || view.Queued != 2 || view.Limit != 1 {
		t.Fatal(view)
	}
	store, err = openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	router = (&api{store, testAdmin, testWorker}).router()
	call(t, router, "POST", "/api/runs/"+first.ID+"/cancel", testAdmin, "", 200)
	now := time.Now().UTC().Add(2 * time.Minute)
	if err := store.tickIfDue(now); err != nil {
		t.Fatal(err)
	}
	admitted := parse[Run](t, call(t, router, "GET", "/api/runs/"+second.ID, testAdmin, "", 200))
	waiting := parse[Run](t, call(t, router, "GET", "/api/runs/"+third.ID, testAdmin, "", 200))
	if admitted.Status != "RUNNING" || admitted.Admitted == nil || !admitted.Admitted.Equal(now) ||
		waiting.Status != "QUEUED" || len(waiting.Tasks) != 0 {
		t.Fatalf("expected oldest run admitted after restart: %s, %s", admitted.Status, waiting.Status)
	}
	if err := store.tickIfDue(now.Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	expired := parse[Run](t, call(t, router, "GET", "/api/runs/"+second.ID, testAdmin, "", 200))
	if expired.Status != "TIMED_OUT" {
		t.Fatal(expired.Status)
	}
	call(t, router, "POST", "/api/runs/"+third.ID+"/cancel", testAdmin, "", 200)
	fourth := parse[Run](t, call(t, router, "POST", workflow+"/1/start", testAdmin, "{}", 201))
	fifth := parse[Run](t, call(t, router, "POST", workflow+"/1/start", testAdmin, "{}", 201))
	if fourth.Status != "RUNNING" || fifth.Status != "QUEUED" {
		t.Fatalf("unexpected states before removing limit: %s, %s", fourth.Status, fifth.Status)
	}
	call(t, router, "PUT", policy, testAdmin, `{"limit":0}`, 200)
	if err := store.tickIfDue(time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	view = parse[concurrencyView](t, call(t, router, "GET", policy, testAdmin, "", 200))
	if view.Active != 2 || view.Queued != 0 || view.Limit != 0 {
		t.Fatal(view)
	}
}

func TestWorkflowConcurrencySharesCapacityAcrossPostgresReplicas(t *testing.T) {
	dsn := os.Getenv("BATUTA_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("BATUTA_TEST_DATABASE_URL not set")
	}
	database, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	schema := "batuta_admission_" + newID()
	if _, err := database.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	defer database.Exec("DROP SCHEMA " + schema + " CASCADE")
	target, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	options := target.Query()
	options.Set("search_path", schema)
	target.RawQuery = options.Encode()
	left, err := openPostgres(target.String(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer left.close()
	right, err := openPostgres(target.String(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer right.close()
	a, b := &api{left, testAdmin, testWorker}, &api{right, testAdmin, testWorker}
	h := a.router()
	call(t, h, "PUT", "/api/workflows/orders/1", testAdmin, `{"steps":[{"id":"hold","type":"HUMAN"}]}`, 201)
	call(t, h, "PUT", "/api/workflows/orders/concurrency", testAdmin, `{"limit":1}`, 200)
	var wg sync.WaitGroup
	var results [2]*Run
	var errors [2]error
	for i, handler := range []*api{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], _, errors[i] = handler.startWorkflow(principal{}, "orders", 1, "", startRequest{})
		}()
	}
	wg.Wait()
	for _, err := range errors {
		if err != nil {
			t.Fatal(err)
		}
	}
	view := parse[concurrencyView](t, call(t, h, "GET", "/api/workflows/orders/concurrency", testAdmin, "", 200))
	if view.Active != 1 || view.Queued != 1 || results[0].Status == results[1].Status {
		t.Fatalf("states %s and %s: %+v", results[0].Status, results[1].Status, view)
	}
}
