package main

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPostgresTwoReplicasDoNotDuplicateClaims(t *testing.T) {
	dsn := os.Getenv("BATUTA_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("BATUTA_TEST_DATABASE_URL not set")
	}
	parsed, err := url.Parse(dsn)
	if err != nil || parsed.Host == "" {
		t.Fatal("use a PostgreSQL URL")
	}
	database, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	schema := "batuta_test_" + newID()
	if _, err = database.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	defer database.Exec("DROP SCHEMA " + schema + " CASCADE")
	options := parsed.Query()
	options.Set("search_path", schema)
	parsed.RawQuery = options.Encode()
	a, err := openPostgres(parsed.String(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer a.close()
	b, err := openPostgres(parsed.String(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer b.close()
	ha, hb := (&api{a, testAdmin, testWorker}).router(), (&api{b, testAdmin, testWorker}).router()
	call(t, ha, "PUT", "/api/workflows/work/1", testAdmin, `{"steps":[{"id":"work","type":"WORKER","queue":"x"}]}`, 201)
	run := parse[Run](t, call(t, hb, "POST", "/api/workflows/work/1/start", testAdmin, "{}", 201))
	var claims [2]*Claim
	var errs [2]error
	var wg sync.WaitGroup
	for i, store := range []*Store{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = store.update(func(s *State) error { claims[i] = s.poll("x", "worker", time.Now()); return nil })
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	var claim *Claim
	count := 0
	for _, possible := range claims {
		if possible != nil {
			claim = possible
			count++
		}
	}
	if count != 1 || claim.RunID != run.ID {
		t.Fatalf("claims=%+v run=%s", claims, run.ID)
	}
	request, _ := json.Marshal(Object{"lease": claim.Task.Lease, "output": Object{"from": "another replica"}})
	path := "/api/worker/tasks/" + claim.Task.ID + "/complete"
	call(t, ha, "POST", path, testWorker, string(request), 204)
	call(t, hb, "POST", path, testWorker, string(request), 204)
	r := parse[Run](t, call(t, hb, "GET", "/api/runs/"+run.ID, testAdmin, "", 200))
	if r.Status != "COMPLETED" || last(&r, "work").Output["from"] != "another replica" {
		t.Fatalf("%+v", r)
	}

	call(t, ha, "PUT", "/api/queues/x/pause", testAdmin, `{"paused":true}`, 200)
	var replies [2]*httptest.ResponseRecorder
	for i, handler := range []http.Handler{ha, hb} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			replies[i] = replayCall(handler, "/api/runs/"+run.ID+"/restart", "cross-replica-restart", "")
		}()
	}
	wg.Wait()
	var restarted [2]Run
	for i, reply := range replies {
		if reply.Code != 200 {
			t.Fatalf("replica %d returned HTTP %d", i, reply.Code)
		}
		restarted[i] = parse[Run](t, reply.Body.Bytes())
	}
	if restarted[0].ID != restarted[1].ID {
		t.Fatal("a retry across replicas created two executions")
	}
	call(t, hb, "POST", "/api/worker/poll/x", testWorker, `{"workerId":"second"}`, 204)
	call(t, hb, "PUT", "/api/queues/x/pause", testAdmin, `{"paused":false}`, 200)
	claimedAgain := parse[Claim](t, call(t, ha, "POST", "/api/worker/poll/x", testWorker, `{"workerId":"first"}`, 200))
	if claimedAgain.RunID != restarted[0].ID {
		t.Fatal("resuming on another replica did not release the restarted execution")
	}
}

func TestQueueLimitsDomainBatchAndReceipts(t *testing.T) {
	store, _ := openStore("")
	h := (&api{store, testAdmin, testWorker}).router()
	call(t, h, "POST", "/api/metadata/taskdefs", testAdmin, `[{"name":"stock","concurrentExecLimit":1,"rateLimitPerFrequency":2,"rateLimitFrequencyInSeconds":60}]`, 204)
	call(t, h, "PUT", "/api/workflows/stock/1", testAdmin, `{"steps":[{"id":"w","type":"WORKER","queue":"stock"}]}`, 201)
	startPath := "/api/workflows/stock/1/start"
	low := parse[Run](t, call(t, h, "POST", startPath, testAdmin, `{"priority":2,"taskToDomain":{"*":"ops"}}`, 201))
	high := parse[Run](t, call(t, h, "POST", startPath, testAdmin, `{"priority":20,"taskToDomain":{"stock":"ops"}}`, 201))
	call(t, h, "POST", startPath, testAdmin, `{"priority":5,"taskToDomain":{"stock":"ops"}}`, 201)
	call(t, h, "POST", "/api/worker/poll/stock", testWorker, `{"workerId":"default"}`, 204)
	batchPath := "/api/tasks/poll/batch/stock?workerid=test&domain=ops&count=3&timeout=0"
	batch := parse[[]Object](t, call(t, h, "GET", batchPath, testWorker, "", 200))
	if len(batch) != 1 || batch[0]["workflowInstanceId"] != high.ID {
		t.Fatal(batch)
	}
	call(t, h, "GET", batchPath, testAdmin, "", 401)
	if empty := parse[[]Object](t, call(t, h, "GET", batchPath, testWorker, "", 200)); len(empty) != 0 {
		t.Fatal(empty)
	}
	task := batch[0]["taskId"].(string)
	call(t, h, "POST", "/api/tasks/"+task+"/log?workerid=test", testWorker, "finished", 204)
	call(t, h, "GET", "/api/tasks/"+task+"/log", testWorker, "", 401)
	logs := parse[[]Object](t, call(t, h, "GET", "/api/tasks/"+task+"/log", testAdmin, "", 200))
	if len(logs) != 1 || logs[0]["log"] != "finished" {
		t.Fatal(logs)
	}
	body, _ := json.Marshal(Object{"taskId": task, "workflowInstanceId": high.ID, "workerId": "test", "status": "COMPLETED"})
	call(t, h, "POST", "/api/tasks", testWorker, string(body), 200)
	second := parse[[]Claim](t, call(t, h, "POST", "/api/worker/poll/stock/batch", testWorker, `{"workerId":"other","domain":"ops","count":3}`, 200))
	if len(second) != 1 || second[0].RunID == low.ID {
		t.Fatal(second)
	}
	finish, _ := json.Marshal(Object{"lease": second[0].Task.Lease, "output": Object{"reserved": true}})
	path := "/api/worker/tasks/" + second[0].Task.ID + "/complete"
	call(t, h, "POST", path, testWorker, string(finish), 204)
	call(t, h, "POST", path, testWorker, string(finish), 204)
	limited := parse[[]Object](t, call(t, h, "GET", batchPath, testWorker, "", 200))
	if len(limited) != 0 {
		t.Fatal(limited)
	}
}

func TestScheduledRunsAndSchemaVersions(t *testing.T) {
	store, _ := openStore("")
	h := (&api{store, testAdmin, testWorker}).router()
	call(t, h, "POST", "/api/schema", testAdmin, `{"name":"ticket","schema":{"type":"object","properties":{"id":{"type":"integer"}},"required":["id"],"additionalProperties":false}}`, 201)
	call(t, h, "PUT", "/api/workflows/ticket/1", testAdmin, `{"inputSchema":{"name":"ticket"},"steps":[{"id":"noop","type":"NOOP"}]}`, 201)
	call(t, h, "POST", "/api/schema", testAdmin, `{"name":"ticket","version":2,"schema":{"type":"object","required":["description"]}}`, 201)
	call(t, h, "POST", "/api/workflows/ticket/1/start", testAdmin, `{"input":{"description":"new contract"}}`, 400)
	call(t, h, "POST", "/api/workflows/ticket/1/start", testAdmin, `{"input":{"id":17}}`, 201)
	call(t, h, "PUT", "/api/schedules/check/next", testAdmin, `{}`, 404)
	call(t, h, "PUT", "/api/schedules/check", testAdmin, `{"workflow":"ticket","version":1,"cron":"15 8 * * *","timezone":"America/Sao_Paulo","input":{"id":18},"enabled":true}`, 200)
	if err := store.update(func(s *State) error {
		schedule := s.Schedules["check"]
		past := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
		if err := schedule.updateNext(past); err != nil {
			return err
		}
		if at := *schedule.Next; at.Hour() != 11 || at.Minute() != 15 {
			t.Fatal(at)
		}
		s.Schedules["check"] = schedule
		due := *schedule.Next
		s.tick(due)
		first := s.Schedules["check"].LastRun
		if first == "" {
			t.Fatal(s.Schedules["check"])
		}
		s.tick(due)
		if first != s.Schedules["check"].LastRun {
			t.Fatal("duplicate scheduled run")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	call(t, h, "POST", "/api/schedules/check/run", testAdmin, "", 201)
}

func TestIdempotencyRejectsDifferentPayload(t *testing.T) {
	store, _ := openStore("")
	h := (&api{store, testAdmin, testWorker}).router()
	call(t, h, "PUT", "/api/workflows/data/1", testAdmin, `{"steps":[{"id":"n","type":"NOOP"}]}`, 201)
	makeRequest := func(body string, want int) Run {
		req := httptest.NewRequest(http.MethodPost, "/api/workflows/data/1/start", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+testAdmin)
		req.Header.Set("Idempotency-Key", "same")
		response := httptest.NewRecorder()
		h.ServeHTTP(response, req)
		if response.Code != want {
			t.Fatalf("got %d want %d: %s", response.Code, want, response.Body)
		}
		return parse[Run](t, response.Body.Bytes())
	}
	id := makeRequest(`{"input":{"i":1}}`, 201).ID
	if current := makeRequest(`{"input":{"i":1}}`, 200).ID; id != current {
		t.Fatal(current)
	}
	makeRequest(`{"input":{"i":2}}`, 409)
}
