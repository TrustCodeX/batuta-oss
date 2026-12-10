package main

import (
	"database/sql"
	"encoding/json"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPostgresHistoryMatchesFileFiltersAndDeletion(t *testing.T) {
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
	schema := "batuta_test_" + newID()
	if _, err := db.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP SCHEMA " + schema + " CASCADE")
	q := connection.Query()
	q.Set("search_path", schema)
	connection.RawQuery = q.Encode()
	pg, err := openPostgres(connection.String(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer pg.close()
	file, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	for _, store := range []*Store{pg, file} {
		store.retentionDir = t.TempDir()
		err := store.update(func(s *State) error {
			for i, run := range []*Run{
				{ID: "first", Definition: Definition{Name: "smoke", Version: 1}, Correlation: "Probe", Status: "COMPLETED"},
				{ID: "second", Definition: Definition{Name: "test", Version: 1}, Correlation: "Probe", Status: "FAILED"},
				{ID: "hidden", Definition: Definition{Name: "smoke", Version: 1}, Implicit: true, Status: "COMPLETED"},
			} {
				run.Created, run.Updated = base.Add(time.Hour*time.Duration(i)), base.Add(time.Hour*time.Duration(i))
				s.Runs[run.ID] = run
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if count := len(pg.state.Runs); count != 0 {
		t.Fatalf("historical runs retained in the PostgreSQL cache: %d", count)
	}
	if err := pg.updateActive(func(state *State) error {
		state.Schedules["fleet"] = Schedule{Name: "fleet", Enabled: true, Last: &base}
		key := fingerprint([]any{"fleet", base.UnixNano()})
		state.ScheduleExecutions[key] = ScheduleExecution{ID: key, Run: "second", Status: "EXECUTED"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	pg.metricsToken = "postgres-schedule-metrics-fixture"
	newHandler := func(store *Store) *api { return &api{store, testAdmin, testWorker} }
	memRouter, pgRouter := newHandler(file).router(), newHandler(pg).router()
	for _, query := range []string{
		"", "?q=pRoBe", "?workflow=smoke&includeInternal=false", "?status=COMPLETED&offset=1&limit=1",
		"?from=2026-12-01T10:00:00Z&to=2026-12-01T11:00:00Z", "?offset=1000",
	} {
		path := "/api/runs" + query
		mem := parse[Object](t, call(t, memRouter, "GET", path, testAdmin, "", 200))
		sql := parse[Object](t, call(t, pgRouter, "GET", path, testAdmin, "", 200))
		if !reflect.DeepEqual(mem, sql) {
			t.Fatalf("%s: memory=%v PostgreSQL=%v", path, mem, sql)
		}
	}
	for _, store := range []*Store{file, pg} {
		if err := store.update(func(state *State) error {
			state.Schedules["fleet"] = Schedule{Name: "fleet", Enabled: true, Last: &base, LastRun: "last-scheduled"}
			key := fingerprint([]any{"fleet", base.UnixNano()})
			state.ScheduleExecutions[key] = ScheduleExecution{ID: key, Run: "second", Status: "EXECUTED"}
			for _, run := range []*Run{
				{ID: "runs-with-children", Status: "COMPLETED", Tasks: map[string][]*Task{"step": {{Child: "one-child", Children: []string{"part-child", "expired-child"}}}}},
				{ID: "one-child", Status: "COMPLETED"},
				{ID: "part-child", Status: "COMPLETED"},
				{ID: "runs-parent", Status: "COMPLETED"},
				{ID: "uses-parent", Parent: "runs-parent", Status: "COMPLETED", Implicit: true},
				{ID: "runs-previous", Status: "COMPLETED"},
				{ID: "rerun", Previous: "runs-previous", Status: "FAILED"},
				{ID: "last-scheduled", Status: "COMPLETED"},
				{ID: "runs-active", Status: "RUNNING"},
				{ID: "runs-stale", Parent: "expired-parent", Previous: "expired-rerun", Status: "COMPLETED"},
			} {
				run.Created, run.Updated = base, base
				state.Runs[run.ID] = run
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, query := range []string{"", "&q=runs-&includeInternal=false"} {
		path := "/api/runs?includeDeletionStatus=true" + query
		mem := parse[Object](t, call(t, memRouter, "GET", path, testAdmin, "", 200))
		sql := parse[Object](t, call(t, pgRouter, "GET", path, testAdmin, "", 200))
		if !reflect.DeepEqual(mem, sql) {
			t.Fatalf("%s: memory=%v PostgreSQL=%v", path, mem, sql)
		}
		statuses := map[string]string{}
		for _, value := range sql["items"].([]any) {
			item := value.(map[string]any)
			statuses[item["id"].(string)] = item["deletionStatus"].(string)
		}
		if statuses["runs-with-children"] != "related" || statuses["runs-parent"] != "related" ||
			statuses["runs-previous"] != "related" || statuses["runs-stale"] != "eligible" || statuses["runs-active"] != "active" {
			t.Fatalf("incorrect eligibility: %v", statuses)
		}
		if query == "" && (statuses["one-child"] != "related" || statuses["part-child"] != "related" ||
			statuses["first"] != "eligible" || statuses["second"] != "scheduled" || statuses["last-scheduled"] != "scheduled") {
			t.Fatalf("incorrect full-page eligibility: %v", statuses)
		}
	}
	// Remove fixtures before checking the existing cache and metrics assertions.
	if err := pg.update(func(state *State) error {
		for id := range state.Runs {
			if id != "first" && id != "second" && id != "hidden" {
				delete(state.Runs, id)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	const scopedToken = "workflow-client-postgres-test"
	pg.workflowClient, err = newWorkflowClientAccess(scopedToken, "smoke", testAdmin, testWorker, pg.metricsToken)
	if err != nil {
		t.Fatal(err)
	}
	call(t, pgRouter, "GET", "/api/workflow/first?includeTasks=false", scopedToken, "", 200)
	call(t, pgRouter, "GET", "/api/workflow/second?includeTasks=false", scopedToken, "", 404)
	metrics := string(call(t, pgRouter, "GET", "/metrics", pg.metricsToken, "", 200))
	if !strings.Contains(metrics, `batuta_workflow_runs{status="COMPLETED"} 1`) {
		t.Fatal("closed executions missing from SQL metrics")
	}
	if !strings.Contains(metrics, `batuta_schedule_last_automatic_slot_failed{schedule="fleet"} 1`) {
		t.Fatal("last failed run disappeared from scheduler metrics after leaving the cache")
	}
	if err := pg.update(func(state *State) error {
		state.Runs["parent"] = &Run{ID: "parent", Status: "RUNNING", Created: base, Updated: base}
		state.Runs["completed-child"] = &Run{ID: "completed-child", Parent: "parent", Status: "COMPLETED", Created: base, Updated: base}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	replica, err := openPostgres(connection.String(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer replica.close()
	if len(replica.state.Runs) != 2 || replica.state.Runs["completed-child"] == nil {
		t.Fatal("finished child of an active execution was evicted after reload")
	}
	if err := replica.updateActive(func(state *State) error {
		state.Runs["parent"].Status = "COMPLETED"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(replica.state.Runs) != 0 {
		t.Fatal("finished family remained in the active cache")
	}
	if err := pg.update(func(state *State) error {
		state.Runs["completed-child"].Tasks = map[string][]*Task{"step": {
			{ID: "first-try", Ref: "step", Attempt: 1, Worker: "worker-a", Logs: []Log{{At: base, Message: "first attempt"}}},
			{ID: "second-try", Ref: "step", Attempt: 2, Worker: "worker-b", Logs: []Log{{At: base.Add(time.Second), Message: "second attempt"}}},
		}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	workerLogs := parse[struct {
		Items []runWorkerLog
		Total int
	}](t, call(t, pgRouter, "GET", "/api/runs/completed-child/worker-logs", testAdmin, "", 200))
	if workerLogs.Total != 2 || len(workerLogs.Items) != 2 || workerLogs.Items[0].TaskID != "second-try" || workerLogs.Items[1].TaskID != "first-try" {
		t.Fatalf("historical log stream lost attempts: %+v", workerLogs)
	}
	call(t, pgRouter, "GET", "/api/runs/completed-child", testAdmin, "", 200)
	reply := call(t, pgRouter, "DELETE", "/api/runs/first", testAdmin, "", 200)
	var export runRemoval
	if err := json.Unmarshal(reply, &export); err != nil {
		t.Fatal(err)
	}
	call(t, pgRouter, "GET", "/api/exports/deletions/"+export.Archive, testAdmin, "", 200)
	call(t, pgRouter, "GET", "/api/runs/first", testAdmin, "", 404)
	items := parse[Object](t, call(t, pgRouter, "GET", "/api/runs?workflow=smoke", testAdmin, "", 200))
	if items["total"] != float64(1) {
		t.Fatalf("deleted row appears in PostgreSQL history: %v", items)
	}
}

func TestPostgresScopedClientsAccessLoopIterations(t *testing.T) {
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
	schema := "batuta_test_" + newID()
	if _, err := db.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP SCHEMA " + schema + " CASCADE")
	query := connection.Query()
	query.Set("search_path", schema)
	connection.RawQuery = query.Encode()
	store, err := openPostgres(connection.String(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	checkScopedClientsAccessLoopIterations(t, store)
}
