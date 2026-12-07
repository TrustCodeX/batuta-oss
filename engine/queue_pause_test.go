package main

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func TestQueuePausePersistsWithoutInterruptingActiveAttempts(t *testing.T) {
	state := filepath.Join(t.TempDir(), "batuta.json")
	store, err := openStore(state)
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	workflow := "/api/workflows/pause-stock/1"
	call(t, h, "PUT", workflow, testAdmin, `{"steps":[{"id":"reserve","type":"WORKER","queue":"stock"}]}`, 201)
	call(t, h, "POST", workflow+"/start", testAdmin, `{"taskToDomain":{"stock":"west"}}`, 201)
	active := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/stock", testWorker, `{"workerId":"first","domain":"west"}`, 200))
	path := "/api/queues/stock/pause?domain=west"
	call(t, h, "PUT", path, testWorker, `{"paused":true}`, 401)
	call(t, h, "PUT", path, testAdmin, `{}`, 400)
	pause := call(t, h, "PUT", path, testAdmin, `{"paused":true,"reason":"manutenção"}`, 200)
	repeated := call(t, h, "PUT", path, testAdmin, `{"paused":true}`, 200)
	if string(pause) != string(repeated) {
		t.Fatal("repeating pause replaced its timestamp or reason")
	}
	waiting := parse[Run](t, call(t, h, "POST", workflow+"/start", testAdmin, `{"taskToDomain":{"stock":"west"}}`, 201))
	call(t, h, "POST", workflow+"/start", testAdmin, `{}`, 201)

	reopened, err := openStore(state)
	if err != nil {
		t.Fatal(err)
	}
	h = (&api{reopened, testAdmin, testWorker}).router()
	call(t, h, "POST", "/api/worker/poll/stock", testWorker, `{"workerId":"second","domain":"west"}`, 204)
	if batch := call(t, h, "POST", "/api/worker/poll/stock/batch", testWorker,
		`{"workerId":"second","domain":"west","count":2}`, 200); strings.TrimSpace(string(batch)) != "[]" {
		t.Fatal("batch polling while paused must return an empty array")
	}
	call(t, h, "POST", "/api/worker/poll/stock", testWorker, `{"workerId":"other"}`, 200)
	call(t, h, "POST", "/api/worker/tasks/"+active.Task.ID+"/complete", testWorker,
		fmt.Sprintf(`{"lease":%q,"output":{"ok":true}}`, active.Task.Lease), 204)
	metrics := call(t, h, "GET", "/metrics", testAdmin, "", 200)
	if !strings.Contains(string(metrics), `batuta_worker_queue_paused{queue="stock@west"} 1`) {
		t.Fatalf("queue pause is missing from metrics")
	}

	watcher := reopened.watchQueue("stock@west")
	defer reopened.releaseQueueWatch("stock@west", watcher)
	signal := reopened.queueChange(watcher)
	call(t, h, "PUT", path, testAdmin, `{"paused":false}`, 200)
	select {
	case <-signal:
	default:
		t.Fatal("resuming a queue did not wake waiting workers")
	}
	claimed := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/stock", testWorker, `{"workerId":"second","domain":"west"}`, 200))
	if claimed.RunID != waiting.ID {
		t.Fatalf("resumed queue returned unexpected work: %s", claimed.RunID)
	}
}
