package main

import (
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRunSignalsPersistConsumeInOrderAndStayScoped(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	store, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	wf := "/api/workflows/inbox/1"
	body := `{"steps":[{"id":"approve","type":"HUMAN"},{"id":"first","type":"WAIT_SIGNAL","signal":"paid","after":["approve"]},
{"id":"second","type":"WAIT_SIGNAL","signal":"paid","after":["first"]}],"output":{"first":"${first.output.amount}","second":"${second.output.amount}"}}`
	call(t, h, "PUT", wf, testAdmin, body, 201)
	r1 := parse[Run](t, call(t, h, "POST", wf+"/start", testAdmin, "{}", 201))
	r2 := parse[Run](t, call(t, h, "POST", wf+"/start", testAdmin, "{}", 201))
	r1Path, r2Path := "/api/runs/"+r1.ID, "/api/runs/"+r2.ID
	signal := func(runPath, key, body string, want int) RunSignal {
		t.Helper()
		req := httptest.NewRequest("POST", runPath+"/signals", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+testAdmin)
		req.Header.Set("Idempotency-Key", key)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("signal returned %d, expected %d: %s", w.Code, want, w.Body)
		}
		if want >= 400 {
			return RunSignal{}
		}
		return parse[RunSignal](t, w.Body.Bytes())
	}
	call(t, h, "POST", r1Path+"/signals", testWorker, `{"name":"paid"}`, 401)
	call(t, h, "POST", r1Path+"/signals", testAdmin, `{"name":"invalid with spaces"}`, 400)
	call(t, h, "GET", r1Path+"/signals?state=invalid", testAdmin, "", 400)
	call(t, h, "POST", r1Path+"/pause", testAdmin, "", 200)
	first := signal(r1Path, "payment-1", `{"name":"paid","payload":{"amount":1}}`, 201)
	otherRun := signal(r2Path, "payment-1", `{"name":"paid","payload":{"amount":99}}`, 201)
	if first.ConsumedAt != nil || first.ID == otherRun.ID {
		t.Fatal("a received signal was consumed while paused or deduplicated globally")
	}
	replayed := signal(r1Path, "payment-1", `{"name":"paid","payload":{"amount":1}}`, 200)
	if replayed.ID != first.ID {
		t.Fatal("duplicate signal did not replay the first response")
	}
	signal(r1Path, "payment-1", `{"name":"paid","payload":{"amount":100}}`, 409)
	signal(r1Path, "payment-1", `{"name":"other","payload":{"amount":1}}`, 409)
	big, _ := json.Marshal(Object{"name": "paid", "payload": Object{"raw": strings.Repeat("big", signalPayloadLimit)}})
	call(t, h, "POST", r1Path+"/signals", testAdmin, string(big), 413)

	store, err = openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	h = (&api{store, testAdmin, testWorker}).router()
	call(t, h, "POST", r1Path+"/resume", testAdmin, "", 200)
	approval := last(&r1, "approve")
	call(t, h, "POST", "/api/tasks/"+approval.ID+"/resolve", testAdmin, `{"output":{"approved":true}}`, 200)
	check := parse[Run](t, call(t, h, "GET", r1Path, testAdmin, "", 200))
	if last(&check, "first").Status != "COMPLETED" || last(&check, "second").Status != "WAITING" {
		t.Fatal("queued signal was not consumed by the first matching step")
	}
	second := signal(r1Path, "payment-2", `{"name":"paid","payload":{"amount":2}}`, 201)
	if second.TaskRef != "second" || second.ConsumedAt == nil {
		t.Fatal("second signal did not continue the next waiting step")
	}
	completed := parse[Run](t, call(t, h, "GET", r1Path, testAdmin, "", 200))
	if completed.Status != "COMPLETED" || completed.Output["first"] != float64(1) || completed.Output["second"] != float64(2) {
		t.Fatalf("unexpected final output: %v", completed.Output)
	}
	carried := parse[RunSignal](t, call(t, h, "GET", r1Path+"/signals/"+first.ID, testAdmin, "", 200))
	if carried.TaskRef != "first" {
		t.Fatal("stored signal lost consumer reference")
	}
	page := parse[struct {
		Items []RunSignal
		Total int
	}](t, call(t, h, "GET", r1Path+"/signals?name=paid&state=consumed&offset=1&limit=1", testAdmin, "", 200))
	if page.Total != 2 || len(page.Items) != 1 || page.Items[0].ID != second.ID {
		t.Fatalf("mis-paginated signals: %+v", page)
	}
	signal(r1Path, "payment-1", `{"name":"paid","payload":{"amount":1}}`, 200)
	signal(r1Path, "late", `{"name":"paid"}`, 409)
	call(t, h, "GET", r1Path+"/signals/"+otherRun.ID, testAdmin, "", 404)
}

func TestChangesObservesDelayedSystemStepWithoutFinalizingRun(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	wf := "/api/workflows/delayed/1"
	call(t, h, "PUT", wf, testAdmin, `{"steps":[{"id":"check","type":"HUMAN","startDelaySeconds":4}]}`, 201)
	run := parse[Run](t, call(t, h, "POST", wf+"/start", testAdmin, "{}", 201))
	if last(&run, "check").Status != "QUEUED" {
		t.Fatal("workflow started the delayed task too early")
	}
	endpoint := "/api/runs/" + run.ID + "/changes?wait=2&after=" + url.QueryEscape(run.Updated.Format(time.RFC3339Nano))
	result := httptest.NewRecorder()
	req := httptest.NewRequest("GET", endpoint, nil)
	req.Header.Set("Authorization", "Bearer "+testAdmin)
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(result, req)
	}()
	if err := store.update(func(s *State) error {
		s.advance(s.Runs[run.ID], run.Created.Add(5*time.Second))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	<-done
	if result.Code != 200 {
		t.Fatalf("watched execution returned %d", result.Code)
	}
	waiting := parse[Run](t, result.Body.Bytes())
	if waiting.Status != "RUNNING" || last(&waiting, "check").Status != "WAITING" || !waiting.Updated.After(run.Updated) {
		t.Fatalf("graph stayed on the previous task status: %+v", waiting)
	}
}
