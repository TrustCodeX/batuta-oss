package main

import (
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestRunGraphChangesAndRedactedAttempts(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	wf := "/api/workflows/watch-test/1"
	call(t, h, "PUT", wf, testAdmin, `{"name":"watch-test","version":1,"steps":[
{"id":"first","type":"SET"},
{"id":"stock","type":"WORKER","queue":"stock","after":["first"]},
{"id":"accept","type":"HUMAN","afterAny":["stock"]}]}`, 201)
	run := parse[Run](t, call(t, h, "POST", wf+"/start", testAdmin, "{}", 201))
	path := "/api/runs/" + run.ID
	graph := parse[struct {
		Nodes []runGraphNode
		Edges []runGraphEdge
	}](t, call(t, h, "GET", path+"/graph", testAdmin, "", 200))
	if len(graph.Nodes) != 3 || graph.Nodes[1].Status != "QUEUED" || graph.Nodes[2].Status != "PENDING" ||
		len(graph.Edges) != 2 || graph.Edges[1].Join != "any" {
		t.Fatalf("unexpected graph %+v", graph)
	}
	query := "?after=" + url.QueryEscape(run.Updated.Format(time.RFC3339Nano))
	call(t, h, "GET", path+"/changes"+query+"&wait=0", testAdmin, "", 204)
	call(t, h, "GET", path+"/changes?wait=11", testAdmin, "", 400)
	call(t, h, "GET", path+"/changes?after=nope", testAdmin, "", 400)
	call(t, h, "GET", path+"/tasks?limit=201", testAdmin, "", 400)
	call(t, h, "GET", path+"/history?offset=-1", testAdmin, "", 400)
	call(t, h, "GET", path+"/graph", testWorker, "", 401)

	watch := httptest.NewRecorder()
	request := httptest.NewRequest("GET", path+"/changes"+query+"&wait=2", nil)
	request.Header.Set("Authorization", "Bearer "+testAdmin)
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(watch, request)
	}()
	claim := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/stock", testWorker, `{"workerId":"test-watch"}`, 200))
	<-done
	if watch.Code != 200 || strings.Contains(watch.Body.String(), claim.Task.Lease) {
		t.Fatalf("unexpected changes response: %d %s", watch.Code, watch.Body)
	}

	taskPath := "/api/task-attempts/" + claim.Task.ID
	attempt := parse[struct {
		RunID string
		Task  Task
	}](t, call(t, h, "GET", taskPath, testAdmin, "", 200))
	if attempt.RunID != run.ID || attempt.Task.ID != claim.Task.ID || attempt.Task.Lease != "" {
		t.Fatalf("unexpected attempt %+v", attempt)
	}
	update := "/api/worker/tasks/" + claim.Task.ID
	call(t, h, "POST", update+"/logs", testWorker, `{"lease":"`+claim.Task.Lease+`","message":"still working"}`, 204)
	logs := parse[struct {
		Items []Log
		Total int
	}](t, call(t, h, "GET", taskPath+"/logs?limit=1", testAdmin, "", 200))
	if logs.Total != 1 || logs.Items[0].Message != "still working" {
		t.Fatalf("unexpected logs %+v", logs)
	}
	baseline := parse[struct{ UpdatedAt time.Time }](t, call(t, h, "GET", path+"?view=compact", testAdmin, "", 200))
	call(t, h, "POST", update+"/logs", testWorker, `{"lease":"`+claim.Task.Lease+`","message":"line one\nline two"}`, 204)
	change := parse[Object](t, call(t, h, "GET", path+"/changes?view=compact&wait=0&after="+
		url.QueryEscape(baseline.UpdatedAt.Format(time.RFC3339Nano)), testAdmin, "", 200))
	if change["workerLogTotal"] != float64(2) || change["status"] != "RUNNING" {
		t.Fatalf("log write did not notify the active execution: %v", change)
	}
	call(t, h, "GET", path+"/worker-logs", testWorker, "", 401)
	call(t, h, "GET", path+"/worker-logs?offset=-1", testAdmin, "", 400)
	call(t, h, "GET", "/api/runs/missing/worker-logs", testAdmin, "", 404)
	page := parse[struct {
		Items []runWorkerLog
		Total int
	}](t, call(t, h, "GET", path+"/worker-logs?limit=1", testAdmin, "", 200))
	if page.Total != 2 || len(page.Items) != 1 || page.Items[0].Message != "line one\nline two" ||
		page.Items[0].Ref != "stock" || page.Items[0].TaskID != claim.Task.ID || page.Items[0].Attempt != 1 || page.Items[0].Worker != "test-watch" {
		t.Fatalf("unexpected execution worker logs: %+v", page)
	}
	call(t, h, "POST", update+"/complete", testWorker, `{"lease":"`+claim.Task.Lease+`","output":{"ok":true}}`, 204)
	previous := parse[struct {
		Items []runWorkerLog
	}](t, call(t, h, "GET", path+"/worker-logs?offset=1&limit=1", testAdmin, "", 200))
	if len(previous.Items) != 1 || previous.Items[0].Message != "still working" {
		t.Fatalf("worker logs disappeared after completion: %+v", previous)
	}
	tasks := parse[struct {
		Items []Task
		Total int
	}](t, call(t, h, "GET", path+"/tasks?status=WAITING&latest=true", testAdmin, "", 200))
	if tasks.Total != 1 || tasks.Items[0].Ref != "accept" {
		t.Fatalf("unexpected tasks %+v", tasks)
	}
	historyPage := parse[struct {
		Items json.RawMessage
		Total int
	}](t, call(t, h, "GET", path+"/history?offset=999", testAdmin, "", 200))
	if historyPage.Total < 2 || string(historyPage.Items) != "[]" {
		t.Fatalf("unexpected history %+v", historyPage)
	}
}

func TestPrometheusCredentialAndRouteCardinality(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	const scrapeToken = "prometheus-token-is-only-for-prometheus"
	store.metricsToken = scrapeToken
	h := (&api{store, testAdmin, testWorker}).router()
	call(t, h, "GET", "/metrics", testWorker, "", 401)
	call(t, h, "GET", "/metrics", testAdmin, "", 401)
	call(t, h, "GET", "/api/metrics", testAdmin, "", 200)
	call(t, h, "GET", "/api/session", scrapeToken, "", 401)
	call(t, h, "GET", "/api/runs/specific-execution-id", testAdmin, "", 404)
	call(t, h, "GET", "/readyz", "", "", 200)
	body := string(call(t, h, "GET", "/metrics", scrapeToken, "", 200))
	for _, want := range []string{"batuta_build_info", "batuta_workflow_runs", "batuta_workflow_duration_seconds_bucket",
		"batuta_worker_queues", "go_goroutines", `batuta_http_requests_total{code="404",method="GET",route="/api/runs/{id}"} 1`} {
		if !strings.Contains(body, want) {
			t.Errorf("missing metric %q", want)
		}
	}
	if strings.Contains(body, scrapeToken) || strings.Contains(body, "specific-execution-id") {
		t.Fatal("request secret or identifier leaked into metrics")
	}
}

func TestScheduleMetricsTrackAutomaticSlotInsteadOfManualRun(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	slot := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	if err := store.update(func(s *State) error {
		s.Schedules["fleet"] = Schedule{Name: "fleet", Enabled: true, Last: &slot, LastRun: "manual"}
		s.Schedules["first"] = Schedule{Name: "first", Enabled: true, LastRun: "manual"}
		s.Schedules["disabled"] = Schedule{Name: "disabled", Last: &slot}
		s.Runs["manual"] = &Run{ID: "manual", Status: "COMPLETED"}
		s.Runs["automatic"] = &Run{ID: "automatic", Status: "TIMED_OUT"}
		key := fingerprint([]any{"fleet", slot.UnixNano()})
		s.ScheduleExecutions[key] = ScheduleExecution{ID: key, Schedule: "fleet", Run: "automatic", Status: "EXECUTED"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	store.metricsToken = "prometheus-token-for-schedule-fixture"
	router := (&api{store, testAdmin, testWorker}).router()
	body := string(call(t, router, "GET", "/metrics", store.metricsToken, "", 200))
	for _, want := range []string{
		`batuta_schedule_last_automatic_slot_failed{schedule="fleet"} 1`,
		`batuta_schedule_last_automatic_slot_failed{schedule="first"} 0`,
		`batuta_schedule_last_automatic_slot_timestamp_seconds{schedule="first"} 0`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing metric %q", want)
		}
	}
	if strings.Contains(body, `schedule="disabled"`) {
		t.Fatal("disabled schedule exported an observation")
	}
}
