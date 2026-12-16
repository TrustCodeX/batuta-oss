package main

import (
	"net/http"
	"net/url"
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestPostgresCompatibleSearchParity(t *testing.T) {
	_, dsn := notificationDB(t)
	pg, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer pg.close()
	file, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	const scoped = "workflow-client-test-token"
	setup := func(store *Store) http.Handler {
		store.workflowClient, err = newWorkflowClientAccess(scoped, "demo", testAdmin, testWorker)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.update(func(s *State) error {
			for i, run := range []*Run{
				{ID: "a", Status: "CANCELED", Reason: "stopped", Priority: 2, Correlation: "Probe", Variables: Object{"ok": true}},
				{ID: "b", Status: "RUNNING", Priority: -2},
				{ID: "c", Status: "FAILED", Parent: "b", Implicit: true},
				{ID: "d", Status: "COMPLETED", Parent: "b", Variables: Object{"private": true}},
				{ID: "e", Status: "RUNNING", Parent: "d", Implicit: true},
			} {
				run.Definition = Definition{Name: "demo", Version: i + 1}
				if i > 1 {
					run.Definition.Name = "other"
				}
				run.Created = time.Date(2026, 1, 1, 0, 0, 0, 999999-i, time.UTC)
				if i == 1 {
					run.Created = run.Created.In(time.FixedZone("offset", -3*3600))
				}
				run.Updated = run.Created.Add(time.Duration(i) * time.Second)
				s.Runs[run.ID] = run
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return (&api{store, testAdmin, testWorker}).router()
	}
	a, b := setup(file), setup(pg)
	cases := []string{"", "size=1&start=1", "start=50", "freeText=PROBE", "freeText=e&size=1&start=1"}
	for _, expr := range []string{
		"status IN (running,terminated) AND workflowName IN (demo)",
		"status = terminated",
		"priority < 0 OR version > 3",
		"status = FAILED OR status = RUNNING",
		"NOT (status IN (RUNNING))",
		"workflowType LIKE 'd%'",
		"endTime = null",
		"correlationId = 'x'' OR 1=1'",
	} {
		cases = append(cases, "query="+url.QueryEscape(expr))
	}
	for field := range workflowSearchFields {
		for _, order := range []string{":ASC", ":DESC"} {
			cases = append(cases, "sort="+field+order)
		}
	}
	for _, token := range []string{testAdmin, scoped} {
		for _, q := range cases {
			path := "/api/workflow/search?" + q
			want := parse[Object](t, call(t, a, "GET", path, token, "", 200))
			got := parse[Object](t, call(t, b, "GET", path, token, "", 200))
			if !reflect.DeepEqual(want, got) {
				t.Fatalf("%s: got %v want %v", q, got, want)
			}
		}
	}
}

func TestPostgresStartWithHistoricalKey(t *testing.T) {
	db, dsn := notificationDB(t)
	store, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	api := &api{store, testAdmin, testWorker}
	h := api.router()
	const body = `{"name":"example","version":1,"steps":[{"id":"one","type":"SET","input":{"x":1}}]}`
	call(t, h, "PUT", "/api/workflows/example/1", testAdmin, body, 201)
	// An unrelated malformed historical task makes a full snapshot fail.
	if _, err := db.Exec(`INSERT INTO batuta_record(bucket,record_key,payload) VALUES ('runs','old','{"id":"old","status":"COMPLETED","tasks":"unexpected","definition":{"name":"old","version":1},"createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z"}')`); err != nil {
		t.Fatal(err)
	}
	call(t, h, "GET", "/api/workflow/search", testAdmin, "", 200)
	call(t, h, "POST", "/api/workflows/validate", testAdmin, body, 200)
	actor := principal{Role: "admin"}
	req := compatibleStartRequest{Name: "example", IdempotencyKey: "same"}
	run, err := api.compatibleStart(actor, req)
	if err != nil || !final(run.Status) {
		t.Fatalf("start %v %v", run, err)
	}
	again, code, err := api.startWorkflow(actor, "example", 1, "same", req.startRequest)
	if err != nil || code != 200 || again.ID != run.ID {
		t.Fatalf("replay %v %d %v", again, code, err)
	}
	req.Strategy = "FAIL"
	if _, err := api.compatibleStart(actor, req); err == nil {
		t.Fatal("accepted duplicate")
	}
	req.Strategy = "FAIL_ON_RUNNING"
	next, err := api.compatibleStart(actor, req)
	if err != nil || next.ID == run.ID {
		t.Fatalf("replacement %v %v", next, err)
	}
	req.Strategy = ""
	replay, err := api.compatibleStart(actor, req)
	if err != nil || replay.ID != next.ID {
		t.Fatalf("replay %v %v", replay, err)
	}
}

func TestConcurrentCompatibleStartsUseOneKey(t *testing.T) {
	_, dsn := notificationDB(t)
	var replicas []*api
	for range 2 {
		store, err := openPostgres(dsn, "")
		if err != nil {
			t.Fatal(err)
		}
		defer store.close()
		replicas = append(replicas, &api{store, testAdmin, testWorker})
	}
	call(t, replicas[0].router(), "PUT", "/api/workflows/example/1", testAdmin, `{"steps":[{"id":"one","type":"SET","input":{"x":1}}]}`, 201)
	req := compatibleStartRequest{Name: "example", IdempotencyKey: "shared"}
	ids := make([]string, 8)
	var wg sync.WaitGroup
	for i := range ids {
		wg.Go(func() {
			run, err := replicas[i%2].compatibleStart(principal{Role: "admin"}, req)
			if err != nil {
				t.Error(err)
				return
			}
			ids[i] = run.ID
		})
	}
	wg.Wait()
	for _, id := range ids {
		if id == "" || id != ids[0] {
			t.Fatalf("different runs for the same key: %v", ids)
		}
	}
}
