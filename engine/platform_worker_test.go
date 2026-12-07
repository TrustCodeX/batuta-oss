package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestPlatformStyleCallbackWithOptInAndLease(t *testing.T) {
	store, _ := openStore("")
	h := (&api{store, testAdmin, testWorker}).router()
	call(t, h, "PUT", "/api/workflows/callback/1", testAdmin, `{"steps":[{"id":"poll","type":"WORKER","queue":"platform"}]}`, 201)
	run := parse[Run](t, call(t, h, "POST", "/api/workflows/callback/1/start", testAdmin, `{}`, 201))
	queue := "/api/tasks/poll/batch/platform?workerid=platform-agent&count=1&timeout=0"
	batch := parse[[]Object](t, call(t, h, "GET", queue, testWorker, "", 200))
	if len(batch) != 1 || batch[0]["taskType"] != "platform" {
		t.Fatal(batch)
	}
	taskID := batch[0]["taskId"].(string)
	callback := Object{"taskId": taskID, "workflowInstanceId": run.ID, "status": "IN_PROGRESS", "callbackAfterSeconds": 5, "outputData": Object{"phase": "first"}}
	body, _ := json.Marshal(callback)
	call(t, h, "POST", "/api/tasks", testWorker, string(body), 409)
	update := httptest.NewRequest(http.MethodPost, "/api/tasks", strings.NewReader(string(body)))
	update.Header.Set("Authorization", "Bearer "+testWorker)
	update.Header.Set("X-Batuta-Lease", batch[0]["batutaLease"].(string))
	response := httptest.NewRecorder()
	h.ServeHTTP(response, update)
	if response.Code != 200 {
		t.Fatalf("%d: %s", response.Code, response.Body)
	}
	if err := store.update(func(s *State) error {
		_, task, _ := s.findTask(taskID)
		task.Ready = time.Now().UTC().Add(-time.Second)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	second := parse[[]Object](t, call(t, h, "GET", queue, testWorker, "", 200))
	if len(second) != 1 || second[0]["taskId"] != taskID || second[0]["outputData"].(Object)["phase"] != "first" {
		t.Fatal(second)
	}
	store.trustLegacyWorkerToken = true
	complete, _ := json.Marshal(Object{"taskId": taskID, "workflowInstanceId": run.ID, "status": "COMPLETED", "outputData": Object{"phase": "last"}})
	call(t, h, "POST", "/api/tasks", testWorker, string(complete), 200)
	completed := parse[Run](t, call(t, h, "GET", "/api/runs/"+run.ID, testAdmin, "", 200))
	if completed.Status != "COMPLETED" || last(&completed, "poll").Output["phase"] != "last" {
		t.Fatal(completed)
	}
}
