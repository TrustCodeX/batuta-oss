package main

import (
	"strings"
	"testing"
)

func TestQueueViewsKeepDomainsAndWorkerLeasesSeparate(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	wf := "/api/workflows/warehouse/1"
	call(t, h, "PUT", wf, testAdmin, `{"steps":[{"id":"reserve","type":"WORKER","queue":"stock","priority":5}]}`, 201)
	west := parse[Run](t, call(t, h, "POST", wf+"/start", testAdmin, `{"priority":7,"taskToDomain":{"stock":"west"}}`, 201))
	call(t, h, "POST", wf+"/start", testAdmin, `{"taskToDomain":{"stock":"east"}}`, 201)
	call(t, h, "POST", wf+"/start", testAdmin, `{}`, 201)
	path := "/api/queues/stock"
	call(t, h, "GET", path+"?domain=unknown", testAdmin, "", 404)
	call(t, h, "GET", path+"?domain=bad%20domain", testAdmin, "", 400)
	call(t, h, "GET", path+"?domain=west", testWorker, "", 401)
	call(t, h, "GET", path+"/tasks?status=COMPLETED", testAdmin, "", 400)
	pending := parse[struct {
		Items []queueTask
		Total int
	}](t, call(t, h, "GET", path+"/tasks?domain=west&status=QUEUED", testAdmin, "", 200))
	if pending.Total != 1 || pending.Items[0].RunID != west.ID || pending.Items[0].Priority != 12 || pending.Items[0].Worker != "" {
		t.Fatalf("invalid pending queue snapshot: %+v", pending)
	}
	claim := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/stock", testWorker, `{"workerId":"west-worker","domain":"west"}`, 200))
	if claim.RunID != west.ID {
		t.Fatal("worker received a task from another domain")
	}
	running := call(t, h, "GET", path+"/tasks?domain=west&status=RUNNING", testAdmin, "", 200)
	if strings.Contains(string(running), claim.Task.Lease) {
		t.Fatal("queue view exposed the worker lease token")
	}
	result := parse[struct {
		Counts        map[string]int
		TotalWorkers  int
		ActiveWorkers int
		Workers       []Worker
	}](t, call(t, h, "GET", path+"?domain=west", testAdmin, "", 200))
	if result.Counts["running"] != 1 || result.Counts["queued"] != 0 ||
		result.ActiveWorkers != 1 || result.TotalWorkers != 1 || result.Workers[0].ID != "west-worker" {
		t.Fatalf("invalid queue overview: %+v", result)
	}
}
