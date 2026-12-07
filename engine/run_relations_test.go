package main

import (
	"fmt"
	"strings"
	"testing"
)

func TestRunRelationsLocateChildBranchAndPreviousExecution(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	call(t, h, "PUT", "/api/workflows/child/1", testAdmin, `{"steps":[{"id":"wait","type":"HUMAN"}]}`, 201)
	call(t, h, "PUT", "/api/workflows/parent/1", testAdmin, `{"steps":[{"id":"branch","type":"SUB_WORKFLOW","workflow":"child","version":1}]}`, 201)
	run := parse[Run](t, call(t, h, "POST", "/api/workflows/parent/1/start", testAdmin, "{}", 201))
	childID := last(&run, "branch").Child
	if childID == "" {
		t.Fatal("subworkflow did not start")
	}
	links := parse[struct {
		Children      []runRelation `json:"children"`
		ChildrenTotal int           `json:"childrenTotal"`
	}](t, call(t, h, "GET", "/api/runs/"+run.ID+"/relations", testAdmin, "", 200))
	if links.ChildrenTotal != 1 || len(links.Children) != 1 || links.Children[0].ID != childID ||
		links.Children[0].Ref != "branch" || links.Children[0].Attempt != 1 {
		t.Fatalf("incorrect child relationship: %+v", links)
	}
	parent := parse[struct {
		Ancestors []summary `json:"ancestors"`
	}](t, call(t, h, "GET", "/api/runs/"+childID+"/relations", testAdmin, "", 200))
	if len(parent.Ancestors) != 1 || parent.Ancestors[0].ID != run.ID {
		t.Fatalf("missing ancestor: %+v", parent)
	}
	call(t, h, "POST", "/api/runs/"+run.ID+"/cancel", testAdmin, "", 200)
	restart := parse[Run](t, call(t, h, "POST", "/api/runs/"+run.ID+"/restart", testAdmin, "", 200))
	lineage := parse[struct {
		Previous summary `json:"previous"`
	}](t, call(t, h, "GET", "/api/runs/"+restart.ID+"/relations", testAdmin, "", 200))
	if lineage.Previous.ID != run.ID {
		t.Fatalf("restart lost the previous execution: %+v", lineage)
	}
	call(t, h, "GET", "/api/runs/nonexistent/relations", testAdmin, "", 404)
}

func TestWorkerFailuresRetainDomainOnRetry(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	definition := "/api/workflows/settle/1"
	call(t, h, "PUT", definition, testAdmin, `{"steps":[{"id":"pay","type":"WORKER","queue":"billing"}]}`, 201)
	start := parse[Run](t, call(t, h, "POST", definition+"/start", testAdmin,
		`{"priority":8,"taskToDomain":{"billing":"payments"}}`, 201))
	claim := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/billing", testWorker,
		`{"workerId":"bill","domain":"payments"}`, 200))
	call(t, h, "POST", "/api/worker/tasks/"+claim.Task.ID+"/fail", testWorker,
		fmt.Sprintf(`{"lease":%q,"message":"gateway declined"}`, claim.Task.Lease), 204)
	path := "/api/task-attempts/failures"
	raw := call(t, h, "GET", path+"?queue=billing&domain=payments&status=FAILED", testAdmin, "", 200)
	failures := parse[struct {
		Items []workerFailure `json:"items"`
		Total int             `json:"total"`
	}](t, raw)
	if failures.Total != 1 || len(failures.Items) != 1 || failures.Items[0].TaskID != claim.Task.ID ||
		failures.Items[0].Error != "gateway declined" || strings.Contains(string(raw), claim.Task.Lease) {
		t.Fatalf("incorrect failure view: %s", raw)
	}
	defaultFailures := parse[struct {
		Total int `json:"total"`
	}](t, call(t, h, "GET", path+"?queue=billing&domain=", testAdmin, "", 200))
	if defaultFailures.Total != 0 {
		t.Fatalf("failed attempt appeared in the default domain")
	}
	call(t, h, "GET", path+"?status=RUNNING", testAdmin, "", 400)
	call(t, h, "GET", path, testWorker, "", 401)
	retry := parse[Run](t, call(t, h, "POST", "/api/runs/"+start.ID+"/retry", testAdmin, "", 200))
	if retry.Previous != start.ID || retry.Priority != 8 || last(&retry, "pay").Domain != "payments" {
		t.Fatalf("retry lost the original delivery scope: %+v", retry)
	}
}
