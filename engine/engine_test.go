package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const testAdmin = "local-admin-token-with-32-bytes"
const testWorker = "local-worker-token-with-32-bytes"

func call(t *testing.T, h http.Handler, method, path, token, body string, want int) []byte {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != want {
		t.Fatalf("%s %s: got %d want %d: %s", method, path, w.Code, want, w.Body)
	}
	return w.Body.Bytes()
}

func parse[T any](t *testing.T, data []byte) T {
	t.Helper()
	var out T
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestPrototypeFromDefinitionToRecoveredRun(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	store, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	body := `{"name":"pedido","version":1,"steps":[
 {"id":"prepare","type":"SET","input":{"item":"${workflow.input.item}"}},
 {"id":"stock","type":"WORKER","queue":"stock","after":["prepare"],"input":{"item":"${prepare.output.item}"},"retries":1},
 {"id":"approve","type":"HUMAN","after":["stock"]},
 {"id":"notify","type":"EVENT","event":"ok","after":["approve"]},
 {"id":"onlyIf","type":"SET","after":["notify"],"when":{"path":"notify.output.yes","equals":false}},
 {"id":"final","type":"JOIN","after":["onlyIf"],"input":{"answer":"${notify.output.yes}"}}],"output":{"answer":"${final.output.answer}"}}`
	wf := "/api/workflows/pedido/1"
	call(t, h, "PUT", wf, testWorker, body, 401)
	call(t, h, "PUT", wf, testAdmin, body, 201)
	call(t, h, "PUT", wf, testAdmin, body, 409)
	r := parse[Run](t, call(t, h, "POST", wf+"/start", testAdmin, `{"input":{"item":"milk"},"correlationId":"order-1"}`, 201))
	var lease Claim
	runPoll := func() Claim {
		return parse[Claim](t, call(t, h, "POST", "/api/worker/poll/stock", testWorker, `{"workerId":"test"}`, 200))
	}
	lease = runPoll()
	if lease.Task.Input["item"] != "milk" {
		t.Fatal(lease.Task.Input)
	}
	update := "/api/worker/tasks/" + lease.Task.ID
	call(t, h, "POST", update+"/fail", testWorker, `{"lease":"wrong"}`, 409)
	call(t, h, "POST", update+"/fail", testWorker, `{"lease":"`+lease.Task.Lease+`","message":"temporary error"}`, 204)
	lease = runPoll()
	if lease.Task.Attempt != 2 {
		t.Fatal(lease.Task.Attempt)
	}
	// Reopen the state with a worker lease outstanding.
	store, err = openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	h = (&api{store, testAdmin, testWorker}).router()
	update = "/api/worker/tasks/" + lease.Task.ID
	call(t, h, "POST", update+"/heartbeat", testWorker, `{"lease":"`+lease.Task.Lease+`"}`, 204)
	call(t, h, "POST", update+"/logs", testWorker, `{"lease":"`+lease.Task.Lease+`","message":"stock reserved"}`, 204)
	call(t, h, "POST", update+"/complete", testWorker, `{"lease":"`+lease.Task.Lease+`","output":{"reserved":true}}`, 204)
	runPath := "/api/runs/" + r.ID
	r = parse[Run](t, call(t, h, "GET", runPath, testAdmin, "", 200))
	if len(last(&r, "stock").Logs) != 1 {
		t.Fatal("log missing")
	}
	human := last(&r, "approve")
	call(t, h, "POST", "/api/tasks/"+human.ID+"/resolve", testAdmin, `{"output":{"approved":true}}`, 200)
	call(t, h, "POST", "/api/events", testAdmin, `{"name":"ok","correlationId":"wrong","payload":{"yes":true}}`, 201)
	call(t, h, "POST", "/api/events", testAdmin, `{"name":"ok","correlationId":"order-1","payload":{"yes":true}}`, 201)
	r = parse[Run](t, call(t, h, "GET", runPath, testAdmin, "", 200))
	if r.Status != "COMPLETED" || r.Output["answer"] != true || last(&r, "onlyIf").Status != "SKIPPED" {
		t.Fatalf("%+v", r)
	}
}

func TestConcurrentPollDoesNotDuplicateAndExpiryRetries(t *testing.T) {
	store, _ := openStore("")
	now := time.Now().UTC()
	d := Definition{Name: "lease", Version: 1, Steps: []Step{{ID: "work", Type: "WORKER", Queue: "stock", Retries: 1}}}
	var id string
	if err := store.update(func(s *State) error {
		r := s.start(d, nil, "", "", "", now)
		id = r.ID
		s.advance(r, now)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	claims := make(chan *Claim, 10)
	var wg sync.WaitGroup
	for i := 0; i < cap(claims); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			store.update(func(s *State) error { claims <- s.poll("stock", "worker", now); return nil })
		}()
	}
	wg.Wait()
	close(claims)
	received := 0
	for claim := range claims {
		if claim != nil {
			received++
		}
	}
	if received != 1 {
		t.Fatalf("received %d", received)
	}
	if err := store.update(func(s *State) error {
		s.tick(now.Add(workerLease))
		attempts := s.Runs[id].Tasks["work"]
		if len(attempts) != 2 || attempts[0].Status != "TIMED_OUT" || attempts[1].Status != "QUEUED" {
			t.Fatalf("%+v", attempts)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestCompatibleWorkflowAndWorker(t *testing.T) {
	store, _ := openStore("")
	h := (&api{store, testAdmin, testWorker}).router()
	call(t, h, "POST", "/api/metadata/taskdefs", testAdmin, `[{"name":"stock","retryCount":1}]`, 204)
	call(t, h, "POST", "/api/metadata/workflow", testAdmin, `{"name":"legacy","version":1,"tasks":[{"name":"stock","type":"SIMPLE","taskReferenceName":"step","inputParameters":{"id":"${workflow.workflowId}"}},{"name":"approve","type":"HUMAN","taskReferenceName":"approve"}]}`, 201)
	id := string(call(t, h, "POST", "/api/workflow/legacy?version=1", testAdmin, `{}`, 200))
	p := parse[Object](t, call(t, h, "GET", "/api/tasks/poll/stock?workerid=worker1", testWorker, "", 200))
	if p["inputData"].(Object)["id"] != id {
		t.Fatal(p)
	}
	update := `{"taskId":"` + p["taskId"].(string) + `","workflowInstanceId":"` + id + `","workerId":"worker1","status":"COMPLETED"}`
	call(t, h, "POST", "/api/tasks", testWorker, update, 200)
	active := parse[Object](t, call(t, h, "GET", "/api/workflow/search?query=status%20IN%20(RUNNING)", testAdmin, "", 200))
	if active["totalHits"] != float64(1) {
		t.Fatal(active)
	}
	r := parse[Run](t, call(t, h, "GET", "/api/runs/"+id, testAdmin, "", 200))
	human := last(&r, "approve").ID
	update = `{"taskId":"` + human + `","workflowInstanceId":"` + id + `","status":"COMPLETED"}`
	call(t, h, "POST", "/api/tasks", testWorker, update, 403)
	call(t, h, "POST", "/api/tasks", testAdmin, update, 200)
	closed := parse[Object](t, call(t, h, "GET", "/api/workflow/"+id, testAdmin, "", 200))
	if closed["status"] != "COMPLETED" {
		t.Fatal(closed)
	}
}

func TestRetryRequiresFreshHumanApproval(t *testing.T) {
	now := time.Now().UTC()
	store, _ := openStore("")
	s := &store.state
	denied := false
	d := Definition{Name: "workflow", Version: 1, Restartable: &denied, Steps: []Step{
		{ID: "gate", Type: "HUMAN"},
		{ID: "work", Type: "WORKER", Queue: "work", After: []string{"gate"}},
	}}
	r := s.start(d, nil, "", "", "", now)
	s.advance(r, now)
	last(r, "gate").finish("COMPLETED", nil, "", now)
	s.advance(r, now)
	last(r, "work").finish("FAILED", nil, "failed", now)
	s.advance(r, now)
	if _, err := s.action(r, "restart", now); err == nil {
		t.Fatal("restartable false ignored")
	}
	retried, err := s.action(r, "retry", now)
	if err != nil || last(retried, "gate").Status != "WAITING" || last(retried, "work") != nil {
		t.Fatalf("%+v %v", retried, err)
	}
}
