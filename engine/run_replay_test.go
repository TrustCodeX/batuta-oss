package main

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func replayCall(h http.Handler, path, key, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest("POST", path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testAdmin)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	response := httptest.NewRecorder()
	h.ServeHTTP(response, req)
	return response
}

func TestRunReplayIsAtomicAndPersistsAcrossRestart(t *testing.T) {
	state := filepath.Join(t.TempDir(), "batuta.json")
	store, err := openStore(state)
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	workflow := "/api/workflows/demo-replay/1"
	call(t, h, "PUT", workflow, testAdmin, `{"steps":[{"id":"one","type":"SET"}]}`, 201)
	prior := parse[Run](t, call(t, h, "POST", workflow+"/start", testAdmin, `{}`, 201))
	if prior.Status != "COMPLETED" {
		t.Fatal("fixture must be eligible for restart")
	}
	endpoint := "/api/runs/" + prior.ID
	responses := make(chan *httptest.ResponseRecorder, 8)
	for range cap(responses) {
		go func() { responses <- replayCall(h, endpoint+"/restart", "restart-key", "") }()
	}
	var restarted string
	for range cap(responses) {
		response := <-responses
		if response.Code != 200 {
			t.Fatalf("concurrent replay HTTP %d", response.Code)
		}
		run := parse[Run](t, response.Body.Bytes())
		if restarted != "" && restarted != run.ID {
			t.Fatal("same key created more than one execution")
		}
		restarted = run.ID
	}
	first := replayCall(h, endpoint+"/rerun", "task-key", `{"taskReferenceName":"one","taskInput":{"x":1}}`)
	if first.Code != 201 {
		t.Fatalf("first rerun HTTP %d: %s", first.Code, first.Body.String())
	}
	rerun := parse[Run](t, first.Body.Bytes())
	reopened, err := openStore(state)
	if err != nil {
		t.Fatal(err)
	}
	h = (&api{reopened, testAdmin, testWorker}).router()
	second := replayCall(h, endpoint+"/rerun", "task-key", `{"taskInput":{"x":1},"taskReferenceName":"one"}`)
	if second.Code != 200 || parse[Run](t, second.Body.Bytes()).ID != rerun.ID {
		t.Fatal("rerun receipt was not preserved across restart")
	}
	divergent := replayCall(h, endpoint+"/rerun", "task-key", `{"taskInput":{"x":2},"taskReferenceName":"one"}`)
	if divergent.Code != 409 {
		t.Fatalf("same key with changed input returned HTTP %d", divergent.Code)
	}
	legacy := replayCall(h, "/api/workflow/"+prior.ID+"/restart", "restart-key", "")
	if legacy.Code != 200 || parse[string](t, legacy.Body.Bytes()) != restarted {
		t.Fatal("compatibility alias did not reuse the same result")
	}
	audit := call(t, h, "GET", "/api/audit?action=run.restart", testAdmin, "", 200)
	if count := strings.Count(string(audit), `"action":"run.restart"`); count != 1 {
		t.Fatalf("expected one audit entry for concurrent replays, got %d", count)
	}
}

func TestRestartValidatesBeforeCancelAndReplaysOnce(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	checkRestart(t, h, h)
}

func TestPostgresRestartAcrossReplicas(t *testing.T) {
	_, dsn := notificationDB(t)
	open := func() http.Handler {
		store, err := openPostgres(dsn, "")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { store.close() })
		return (&api{store, testAdmin, testWorker}).router()
	}
	checkRestart(t, open(), open())
}

func checkRestart(t *testing.T, h, other http.Handler) {
	t.Helper()
	const workflow = "/api/workflows/orders/1"
	call(t, h, "PUT", workflow, testAdmin, `{"inputSchema":{"schema":{"type":"object","required":["id"]}},
		"steps":[{"id":"work","type":"WORKER","queue":"jobs"}]}`, 201)
	original := parse[Run](t, call(t, h, "POST", workflow+"/start", testAdmin,
		`{"input":{"id":"first"},"correlationId":"cart","priority":7,"taskToDomain":{"jobs":"north"}}`, 201))
	path := "/api/runs/" + original.ID
	get := func() Run { return parse[Run](t, call(t, other, "GET", path, testAdmin, "", 200)) }
	call(t, h, "POST", path+"/restart", testAdmin, "", 409)
	call(t, h, "POST", path+"/restart", testAdmin, `{"input":{"id":"other"}}`, 409)
	for _, body := range []string{
		`{"cancelCurrent":true,"input":{}}`, `{"cancelCurrent":true,"input":[]}`,
		`{"cancelCurrent":true,"priority":100}`, `{"cancelCurrent":true,"taskToDomain":{"jobs":"bad domain"}}`,
		`{"cancelCurrent":true,"unknown":true}`, `null`, `{"cancelCurrent":true,"input":null}`,
		`{"cancelCurrent":true,"taskToDomain":{"jobs":null}}`, `{"cancelCurrent":true,"priority":null}`,
	} {
		call(t, h, "POST", path+"/restart", testAdmin, body, 400)
	}
	if prior := get(); prior.Status != "RUNNING" || last(&prior, "work").Status != "QUEUED" {
		t.Fatal("invalid request interrupted the original run")
	}
	call(t, h, "POST", path+"/pause", testAdmin, "", 200)
	const body = `{"cancelCurrent":true,"input":{"id":"second"},"correlationId":"","priority":0,"taskToDomain":{}}`
	replies := make(chan *httptest.ResponseRecorder, 4)
	for i := range cap(replies) {
		replica := []http.Handler{h, other}[i%2]
		go func() { replies <- replayCall(replica, path+"/restart", "replace", body) }()
	}
	var id string
	for range cap(replies) {
		response := <-replies
		if response.Code != 200 {
			t.Fatalf("restart failed: %s", response.Body)
		}
		run := parse[Run](t, response.Body.Bytes())
		if (id != "" && id != run.ID) || run.ID == original.ID || run.Previous != original.ID || run.Status != "RUNNING" ||
			run.Input["id"] != "second" || run.Correlation != "" || run.Priority != 0 || len(run.Domains) != 0 ||
			last(&run, "work").Domain != "" || last(&run, "work").ID == last(&original, "work").ID {
			t.Fatalf("unexpected replacement: %+v", run)
		}
		id = run.ID
	}
	if prior := get(); prior.Status != "CANCELED" || last(&prior, "work").Status != "CANCELED" ||
		prior.Input["id"] != "first" || prior.Correlation != "cart" || prior.Priority != 7 || prior.Domains["jobs"] != "north" {
		t.Fatal("restart changed the original parameters or left a task active")
	}
	for _, action := range []string{"run.cancel", "run.restart"} {
		audit := parse[struct{ Items []AuditEntry }](t, call(t, other, "GET", "/api/audit?action="+action, testAdmin, "", 200))
		if len(audit.Items) != 1 || audit.Items[0].Target != original.ID {
			t.Fatalf("expected exactly one %s event: %+v", action, audit)
		}
	}
	// A second operator seeing the old active state must not create another run.
	call(t, h, "POST", path+"/restart", testAdmin, body, 409)
	changed := strings.Replace(body, `,"taskToDomain":{}`, "", 1)
	if replayCall(h, path+"/restart", "replace", changed).Code != 409 {
		t.Fatal("omitting a domain override reused another request")
	}
	again := parse[Run](t, call(t, h, "POST", path+"/restart", testAdmin, `{"input":{"id":"third"}}`, 200))
	if again.Input["id"] != "third" || again.Priority != 7 || again.Correlation != "cart" || last(&again, "work").Domain != "north" {
		t.Fatal("partial replacement did not inherit dispatch settings")
	}
}

func TestRestartRespectsQueueAndRestartable(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	const workflow = "/api/workflows/restart-limit"
	const body = `{"cancelCurrent":true}`
	call(t, h, "PUT", workflow+"/1", testAdmin, `{"restartable":false,"steps":[{"id":"wait","type":"HUMAN"}]}`, 201)
	call(t, h, "PUT", workflow+"/2", testAdmin, `{"steps":[{"id":"wait","type":"HUMAN"}]}`, 201)
	call(t, h, "PUT", workflow+"/concurrency", testAdmin, `{"limit":1}`, 200)
	start := func(version string) Run {
		return parse[Run](t, call(t, h, "POST", workflow+"/"+version+"/start", testAdmin, `{"input":{"n":"1"}}`, 201))
	}
	active, queued := start("1"), start("2")
	call(t, h, "POST", "/api/runs/"+active.ID+"/restart", testAdmin, body, 409)
	next := parse[Run](t, call(t, h, "POST", "/api/runs/"+queued.ID+"/restart", testAdmin, body, 200))
	if queued.Status != "QUEUED" || next.Status != "QUEUED" || next.Input["n"] != "1" || next.Previous != queued.ID ||
		next.Definition.Version != 2 || next.AdmissionOrder <= queued.AdmissionOrder {
		t.Fatalf("restart bypassed workflow admission: %+v", next)
	}
	for id, status := range map[string]string{active.ID: "RUNNING", queued.ID: "CANCELED"} {
		if parse[Run](t, call(t, h, "GET", "/api/runs/"+id, testAdmin, "", 200)).Status != status {
			t.Fatalf("original %s should be %s", id, status)
		}
	}
}

func TestManualScheduleReplayOnlyFiresOnce(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	call(t, h, "PUT", "/api/workflows/manual-replay/1", testAdmin, `{"steps":[{"id":"one","type":"SET"}]}`, 201)
	call(t, h, "PUT", "/api/schedules/manual", testAdmin, `{"workflow":"manual-replay","cron":"5 11 * * *","enabled":false}`, 200)
	path := "/api/schedules/manual/run"
	first := replayCall(h, path, "unique-manual-key", "")
	same := replayCall(h, path, "unique-manual-key", "")
	if first.Code != 201 || same.Code != 200 ||
		parse[Run](t, first.Body.Bytes()).ID != parse[Run](t, same.Body.Bytes()).ID {
		t.Fatalf("manual schedule did not reuse its first execution: %d and %d", first.Code, same.Code)
	}
	call(t, h, "DELETE", "/api/schedules/manual", testAdmin, "", 204)
	if again := replayCall(h, path, "unique-manual-key", ""); again.Code != 200 {
		t.Fatalf("replay of an already accepted request should survive schedule deletion")
	}
}

func TestPostgresRestartOnlyReadsRelevantHistory(t *testing.T) {
	db, dsn := notificationDB(t)
	open := func() http.Handler {
		store, err := openPostgres(dsn, "")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { store.close() })
		return (&api{store, testAdmin, testWorker}).router()
	}
	h, other := open(), open()
	const workflow = "/api/workflows/mapped/1"
	call(t, h, "PUT", workflow, testAdmin, `{"steps":[{"id":"first","type":"SET","input":{"total":"${workflow.input.total}"}},{"id":"second","after":["first"],"type":"SET","input":{"value":"${first.output.total}"}}],"output":{"value":"${second.output.value}"}}`, 201)
	first := parse[Run](t, call(t, h, "POST", workflow+"/start", testAdmin, `{"input":{"total":42}}`, 201))
	// An unrelated terminal record that would fail decoding in a full snapshot.
	if _, err := db.Exec(`INSERT INTO batuta_record(bucket, record_key, payload) VALUES ('runs','unrelated','{"id":"unrelated","status":"COMPLETED","input":"invalid"}')`); err != nil {
		t.Fatal(err)
	}
	path := "/api/runs/" + first.ID + "/restart"
	const body = `{"input":{"total":0}}`
	var id string
	for _, replica := range []http.Handler{other, h} {
		resp := replayCall(replica, path, "replace", body)
		if resp.Code != 200 {
			t.Fatalf("restart: %d %s", resp.Code, resp.Body)
		}
		run := parse[Run](t, resp.Body.Bytes())
		if run.Status != "COMPLETED" || run.Previous != first.ID || run.Output["value"] != float64(0) || (id != "" && id != run.ID) {
			t.Fatalf("unexpected restart: %+v", run)
		}
		id = run.ID
	}
	if replayCall(h, path, "replace", "").Code != 409 {
		t.Fatal("different payload reused the receipt")
	}
	same := parse[Run](t, call(t, other, "POST", path, testAdmin, "", 200))
	if same.ID == id || same.Output["value"] != float64(42) {
		t.Fatalf("unexpected inherited input: %+v", same)
	}
}
