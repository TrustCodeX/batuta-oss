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
