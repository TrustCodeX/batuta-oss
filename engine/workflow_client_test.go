package main

import (
	"fmt"
	"testing"
	"time"
)

func TestWorkflowClientScope(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	const token = "workflow-client-test-token"
	store.workflowClient, err = newWorkflowClientAccess(token, "watcher", testAdmin, testWorker)
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	for _, name := range []string{"watcher", "private"} {
		call(t, h, "PUT", "/api/workflows/"+name+"/1", testAdmin,
			`{"steps":[{"id":"wait","type":"WORKER","queue":"queue"}]}`, 201)
	}
	call(t, h, "PUT", "/api/workflows/watcher/2", testAdmin, `{"environment":"dev","steps":[{"id":"wait","type":"HUMAN"}]}`, 201)
	dev := parse[Run](t, call(t, h, "POST", "/api/workflows/watcher/2/start", testAdmin, `{}`, 201))
	call(t, h, "POST", "/api/workflow/watcher?version=2", token, `{}`, 404)
	call(t, h, "GET", "/api/metadata/workflow/watcher?version=2", token, "", 404)
	call(t, h, "GET", "/api/workflow/"+dev.ID, token, "", 404)
	call(t, h, "DELETE", "/api/workflow/"+dev.ID, token, "", 404)
	watcher := call(t, h, "POST", "/api/workflow/watcher", token, `{}`, 200)
	id := string(watcher)
	private := parse[Run](t, call(t, h, "POST", "/api/workflows/private/1/start", testAdmin, `{}`, 201)).ID
	call(t, h, "GET", "/api/metadata/workflow/watcher", token, "", 200)
	call(t, h, "GET", "/api/metadata/workflow/private", token, "", 404)
	call(t, h, "POST", "/api/workflow/private", token, `{}`, 404)
	call(t, h, "POST", "/api/workflow", token, `{"name":"watcher"}`, 403)
	call(t, h, "GET", "/api/workflow/"+id, token, "", 200)
	call(t, h, "GET", "/api/workflow/"+private, token, "", 404)
	call(t, h, "GET", "/api/workflow/"+private+"/tasks", token, "", 403)
	call(t, h, "POST", "/api/workflow/"+private+"/retry", token, "", 404)
	call(t, h, "POST", "/api/workflow/"+id+"/restart", token, "", 403)
	call(t, h, "DELETE", "/api/workflow/"+private, token, "", 404)
	call(t, h, "GET", "/api/runs", token, "", 403)
	call(t, h, "GET", "/api/schedules", token, "", 403)
	call(t, h, "POST", "/api/tasks", token, "{}", 403)
	call(t, h, "GET", "/api/tasks/poll/batch/queue?workerid=fixture", token, "", 401)
	results := parse[struct {
		Results []struct {
			ID string `json:"workflowId"`
		} `json:"results"`
	}](t, call(t, h, "GET", "/api/workflow/search", token, "", 200))
	if len(results.Results) != 1 || results.Results[0].ID != id {
		t.Fatalf("busca fora do escopo: %+v", results)
	}
	call(t, h, "DELETE", "/api/workflow/"+id, token, "", 200)
}

func TestScopedApprovalOnlyReleasesAllowedHumanGates(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	const approval = "approval-client-test-token"
	const workflow = "workflow-client-test-token"
	store.approvalClient, err = newWorkflowClientAccess(approval, "change", testAdmin, testWorker, workflow)
	if err != nil {
		t.Fatal(err)
	}
	store.workflowClient, err = newWorkflowClientAccess(workflow, "change", testAdmin, testWorker, approval)
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	for _, name := range []string{"change", "private"} {
		call(t, h, "PUT", "/api/workflows/"+name+"/1", testAdmin,
			`{"steps":[{"id":"gate","type":"HUMAN","retries":2},{"id":"apply","type":"WORKER","queue":"fixture","after":["gate"]}]}`, 201)
	}
	start := func(name string) (string, string) {
		run := parse[Run](t, call(t, h, "POST", "/api/workflows/"+name+"/1/start", testAdmin, `{}`, 201))
		return run.ID, run.Tasks["gate"][0].ID
	}
	decision := func(run, task, action, value, token string, want int) {
		call(t, h, "POST", "/api/tasks", token, fmt.Sprintf(
			`{"workflowInstanceId":%q,"taskId":%q,"status":%q,"outputData":{"decision":%q}}`, run, task, action, value), want)
	}
	first, gate := start("change")
	private, privateGate := start("private")
	call(t, h, "GET", "/api/workflow/"+first, approval, "", 403)
	call(t, h, "POST", "/api/workflow/change", approval, "{}", 403)
	decision(first, gate, "COMPLETED", "approved", workflow, 403)
	decision(first, gate, "COMPLETED", "approved", testWorker, 403)
	decision(private, privateGate, "COMPLETED", "approved", approval, 404)
	decision(first, privateGate, "COMPLETED", "approved", approval, 404)
	decision(first, gate, "IN_PROGRESS", "approved", approval, 400)
	decision(first, gate, "COMPLETED", "rejected", approval, 400)
	call(t, h, "POST", "/api/worker/poll/fixture", testWorker, `{"workerId":"worker"}`, 204)
	decision(first, gate, "COMPLETED", "approved", approval, 200)
	decision(first, gate, "COMPLETED", "approved", approval, 409)
	claim := parse[struct {
		RunID string
		Task  Task
	}](t, call(t, h, "POST", "/api/worker/poll/fixture", testWorker, `{"workerId":"worker"}`, 200))
	if claim.RunID != first {
		t.Fatalf("wrong execution released: %s", claim.RunID)
	}
	decision(first, claim.Task.ID, "COMPLETED", "approved", approval, 404)
	call(t, h, "POST", "/api/worker/tasks/"+claim.Task.ID+"/complete", testWorker,
		fmt.Sprintf(`{"lease":%q,"output":{"summary":"fixture changed once"}}`, claim.Task.Lease), 204)
	finished := parse[Run](t, call(t, h, "GET", "/api/runs/"+first, testAdmin, "", 200))
	if finished.Status != "COMPLETED" || len(finished.Tasks["apply"]) != 1 {
		t.Fatalf("approved execution did not complete exactly once: %+v", finished)
	}
	second, rejected := start("change")
	decision(second, rejected, "FAILED", "rejected", approval, 200)
	decision(second, rejected, "COMPLETED", "approved", approval, 409)
	failed := parse[Run](t, call(t, h, "GET", "/api/runs/"+second, testAdmin, "", 200))
	if failed.Status != "FAILED" || len(failed.Tasks["gate"]) != 1 || len(failed.Tasks["apply"]) != 0 {
		t.Fatalf("rejected gate released or retried: %+v", failed)
	}
	canceled, stoppedGate := start("change")
	call(t, h, "DELETE", "/api/workflow/"+canceled, workflow, "", 200)
	decision(canceled, stoppedGate, "COMPLETED", "approved", approval, 409)
	call(t, h, "POST", "/api/worker/poll/fixture", testWorker, `{"workerId":"worker"}`, 204)
}

func TestWorkflowClientRejectsWorkerCredentialPrefix(t *testing.T) {
	if _, err := newWorkflowClientAccess("btw_this-could-be-a-worker-credential", "change"); err == nil {
		t.Fatal("client credential accepted a worker token")
	}
}

func TestScopedClientsAccessLoopIterations(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	checkScopedClientsAccessLoopIterations(t, store)
}

func checkScopedClientsAccessLoopIterations(t *testing.T, store *Store) {
	t.Helper()
	const approval = "approval-client-test-token"
	const workflow = "workflow-client-test-token"
	var err error
	store.approvalClient, err = newWorkflowClientAccess(approval, "review,caller", testAdmin, testWorker, workflow)
	if err != nil {
		t.Fatal(err)
	}
	store.workflowClient, err = newWorkflowClientAccess(workflow, "review,caller", testAdmin, testWorker, approval)
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	const definition = `{"steps":[{"id":"outer","type":"DO_WHILE","loop":{"condition":"false","body":[
		{"id":"inner","type":"DO_WHILE","loop":{"condition":"false","body":[
			{"id":"result","type":"EVENT","event":"review.result"},
			{"id":"gate","type":"HUMAN","after":["result"]}
		]}}
	]}}]}`
	for _, name := range []string{"review", "inline-named"} {
		call(t, h, "PUT", "/api/workflows/"+name+"/1", testAdmin, definition, 201)
	}
	call(t, h, "PUT", "/api/workflows/caller/1", testAdmin,
		`{"steps":[{"id":"invoke","type":"SUB_WORKFLOW","workflow":"inline-named"}]}`, 201)
	start := func(name string) string {
		return string(call(t, h, "POST", "/api/workflow/"+name+"?correlationId=loop-check", workflow, `{}`, 200))
	}
	tick := func() {
		t.Helper()
		for i := 0; i < 6; i++ {
			if err := store.update(func(s *State) error {
				s.tick(time.Now().UTC())
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	run := func(id string) Run {
		return parse[Run](t, call(t, h, "GET", "/api/runs/"+id, testAdmin, "", 200))
	}
	iteration := func(root Run, ref string) Run {
		t.Helper()
		task := last(&root, ref)
		if task == nil || len(task.Children) != 1 {
			t.Fatalf("run %s did not create one iteration for %s", root.ID, ref)
		}
		return run(task.Children[0])
	}
	rootID, callerID := start("review"), start("caller")
	tick()
	outer := iteration(run(rootID), "outer")
	child := iteration(outer, "inner")
	caller := run(callerID)
	named := run(last(&caller, "invoke").Child)
	namedOuter := iteration(named, "outer")
	privateChild := iteration(namedOuter, "inner")
	call(t, h, "POST", "/api/events", testAdmin,
		`{"name":"review.result","correlationId":"loop-check","payload":{"ready":true}}`, 201)
	tick()
	call(t, h, "GET", "/api/workflow/"+child.ID, workflow, "", 200)
	call(t, h, "GET", "/api/runs/"+child.ID+"/steps/result", workflow, "", 200)
	call(t, h, "GET", "/api/runs/"+child.ID+"/graph/mermaid", workflow, "", 200)
	for _, id := range []string{named.ID, namedOuter.ID, privateChild.ID} {
		call(t, h, "GET", "/api/workflow/"+id, workflow, "", 404)
		call(t, h, "GET", "/api/runs/"+id+"/steps/result", workflow, "", 404)
	}
	status := parse[struct {
		Results []struct {
			ID string `json:"workflowId"`
		} `json:"results"`
	}](t, call(t, h, "GET", "/api/workflow/search?query=correlationId%3Dloop-check", workflow, "", 200))
	expected := map[string]bool{rootID: true, outer.ID: true, child.ID: true, callerID: true}
	for _, hit := range status.Results {
		if !expected[hit.ID] {
			t.Fatalf("search returned execution outside scope: %s", hit.ID)
		}
		delete(expected, hit.ID)
	}
	if len(expected) != 0 {
		t.Fatalf("search omitted authorized executions: %v", expected)
	}
	approve := func(id string, status int) {
		t.Helper()
		execution := run(id)
		gate := last(&execution, "gate")
		if gate == nil || gate.Status != "WAITING" {
			t.Fatalf("run %s has no waiting gate", id)
		}
		call(t, h, "POST", "/api/tasks", approval, fmt.Sprintf(
			`{"workflowInstanceId":%q,"taskId":%q,"status":"COMPLETED","outputData":{"decision":"approved"}}`,
			id, gate.ID), status)
	}
	approve(privateChild.ID, 404)
	approve(child.ID, 200)
	tick()
	if got := run(rootID).Status; got != "COMPLETED" {
		t.Fatalf("approved loop did not complete: %s", got)
	}
	call(t, h, "GET", "/api/workflow/"+child.ID, workflow, "", 200)
}
